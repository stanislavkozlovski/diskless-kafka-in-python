# EC2 Loadtest Runbook

This is the end-to-end runbook for running the external-S3 load test on one
fresh Ubuntu 24.04 EC2 instance.

It covers:

- AWS setup
- EC2 instance launch
- repo bootstrap
- preflight validation
- smoke test
- full public demo run
- Grafana access through SSH tunnel or direct public IP
- report, bundle, cleanup, and teardown

This guide is written against the current EC2-first runner in
[`loadtest/ec2.py`](ec2.py) and the main public demo scenario in
[`loadtest/run-configs/public-s3-demo-5m-scaleout.json`](run-configs/public-s3-demo-5m-scaleout.json).

## 1. What You Are Running

The main EC2 demo scenario is:

- [`loadtest/run-configs/public-s3-demo-5m-scaleout.json`](run-configs/public-s3-demo-5m-scaleout.json)

Its current shape is:

- `3` brokers
- `3` consumers
- `3` compactors
- `6` topics x `16` partitions each
- `32 MiB/s` produce target per broker
- `32 MiB/s` consume target per consumer
- `300s` steady-state duration
- `30s` warmup
- `30s` cooldown

The short validation scenario is:

- [`loadtest/run-configs/public-s3-demo-5m.json`](run-configs/public-s3-demo-5m.json)

Use the short scenario through `python3 -m loadtest.ec2 smoke` first. Do not
start with the scaleout run on a fresh box.

## 2. AWS Prerequisites

### 2.1 Create or choose an S3 bucket

Create one bucket in the AWS region where you want to run the test. A dedicated
bucket is simplest because cleanup and cost inspection are clearer.

The EC2 harness uses the bucket for:

- broker writes
- reader fetches
- compactor reads and writes
- bucket usage accounting
- prefix-scoped cleanup

### 2.2 Create an EC2 IAM role for the bucket

The recommended path is to use an EC2 instance profile instead of static AWS
keys in the shell.

Grant the role bucket-scoped access to the test bucket. The current harness
needs at least:

- `s3:GetBucketLocation`
- `s3:ListBucket`
- `s3:GetObject`
- `s3:PutObject`
- `s3:DeleteObject`

Example bucket-scoped policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET/*"
    }
  ]
}
```

Attach that role to the EC2 instance at launch if possible.

### 2.3 Create the security group

Start with the smallest possible inbound surface.

Recommended inbound rules:

- TCP `22` from your current public IP or your company/home CIDR
- no public `3000`
- no public `9090`

If you want Grafana directly on the instance public IP, add:

- TCP `3000` from your chosen source CIDR

Only use `0.0.0.0/0` on `3000` if you explicitly want Grafana public. The
compose stack currently enables anonymous Grafana viewer access and disables the
login form.

Do not open `9090` unless you intentionally want Prometheus public too.

Outbound rules can stay at the default allow-all.

### 2.4 Launch the EC2 instance

Use an Ubuntu 24.04 LTS x86_64 AMI.

Recommended starting point:

- at least `8 vCPU`
- at least `16 GiB` RAM
- at least `100 GiB` gp3 EBS

The exact size depends on how hard you want to push the scenario, but the
scaleout demo is not a tiny single-process benchmark.

When launching the instance:

- place it in a subnet with internet access
- assign a public IPv4 at launch, or plan to associate an Elastic IP after launch
- attach the IAM role from section `2.2`
- attach the security group from section `2.3`
- keep instance metadata enabled so the IAM role works

### 2.5 Verify the subnet is actually public

The simplest working path is a public subnet.

Confirm all of the following are true:

- the subnet route table has `0.0.0.0/0` pointing at an Internet Gateway
- the instance has a public IPv4 address or an Elastic IP
- the security group allows the inbound traffic you expect

If the instance has no stable public IP, allocate and associate an Elastic IP.

## 3. Connect to the Instance

From your laptop:

```bash
ssh ubuntu@<ec2-public-ip>
```

Adjust the username if your AMI uses a different default user.

If you have seen SSH disconnects like `Connection reset by peer` or `Broken pipe`,
start the work inside `tmux` immediately after login so a dropped SSH session
does not kill your long-running test shell.

## 4. Install Host Dependencies

Install the base packages:

```bash
sudo apt-get update
sudo apt-get install -y \
  ca-certificates \
  curl \
  git \
  golang-go \
  jq \
  python3 \
  python3-venv \
  tmux
```

If you want `--with-observability`, also install Docker and Compose:

```bash
sudo apt-get install -y docker.io docker-compose-v2
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
newgrp docker
docker compose version
```

Start a persistent shell:

```bash
tmux new -s llog-ec2
```

If the session already exists later:

```bash
tmux attach -t llog-ec2
```

## 5. Clone the Repos

Clone this repo:

```bash
cd ~
git clone https://github.com/stanislavkozlovski/diskless-python-kafka.git
cd ~/diskless-python-kafka
```

The harness needs an Oxia launcher. The cleanest repo-local path is to clone
the Oxia server checkout into `./oxia-server` before running bootstrap:

```bash
git clone https://github.com/oxia-db/oxia.git oxia-server
```

If you already have an `oxia` binary on `PATH`, you can skip that checkout.

## 6. Create the Repo `.env`

The EC2 runner auto-loads repo-root `.env`. Use it to keep the run repeatable.

Create this file in the repo root:

```bash
cat > .env <<'EOF'
S3_BUCKET=replace-with-your-bucket
AWS_REGION=replace-with-your-region
LLOG_OBSERVABILITY_HOST_GRAFANA_PORT=3000
LLOG_OBSERVABILITY_HOST_PROMETHEUS_PORT=9090
EOF
```

Notes:

- keep `3000` and `9090` if you want predictable ports for SSH tunnels or a
  public Grafana security-group rule
- if you are using AWS S3, do not add `AWS_ACCESS_KEY_ID` or
  `AWS_SECRET_ACCESS_KEY` when the instance role is already attached
- if you are using a non-AWS S3-compatible endpoint, also add
  `LLOG_S3_ENDPOINT_URL=...`

You can also export shell variables for convenience:

```bash
export S3_BUCKET=replace-with-your-bucket
export AWS_REGION=replace-with-your-region
```

## 7. Bootstrap the Repo Runtime

From the repo root:

```bash
cd ~/diskless-python-kafka
python3 -m loadtest.ec2 bootstrap
```

What this does:

- creates `.venv-loadtest`
- upgrades `pip`, `setuptools`, and `wheel`
- installs [`requirements.txt`](../requirements.txt)
- builds cached Go binaries into `.cache/loadtest/bin/`
- builds a cached `oxia` binary too if `./oxia-server` exists

Expected result:

- `.venv-loadtest/bin/python` exists
- `.cache/loadtest/bin/http_hammer` exists
- `.cache/loadtest/bin/consume_hammer` exists
- `.cache/loadtest/bin/oxia` exists if `./oxia-server` was cloned

If bootstrap does not build `oxia`, fix that now before moving on.

## 8. Run Preflight

Run preflight before any smoke or full test.

If you want observability:

```bash
python3 -m loadtest.ec2 preflight \
  --with-observability \
  --scenario loadtest/run-configs/public-s3-demo-5m-scaleout.json \
  --bucket "$S3_BUCKET"
```

If you want a headless run:

```bash
python3 -m loadtest.ec2 preflight \
  --scenario loadtest/run-configs/public-s3-demo-5m-scaleout.json \
  --bucket "$S3_BUCKET"
```

Preflight validates:

- the repo Python runtime
- S3 bucket access
- the resolved bucket region
- the hammer launcher
- the consumer hammer launcher
- the Oxia launcher
- Docker and the observability ports when `--with-observability` is used

What to look for in the JSON output:

- `s3.bucket` is the bucket you expect
- `s3.resolved_region` matches the actual bucket region
- `s3.credential_source` is usually `iam-role` when the EC2 role is being used
- `observability.grafana_port` is the port you plan to expose or tunnel
- `observability.grafana_port_free` is `true`
- `observability.prometheus_port_free` is `true`

Do not continue until preflight passes cleanly.

## 9. Run the Smoke Test First

Run the short smoke test before the full scaleout scenario:

```bash
python3 -m loadtest.ec2 smoke \
  --with-observability \
  --bucket "$S3_BUCKET"
```

Important behavior:

- the smoke test uses the short public scenario
- it cleans up its S3 prefix by default
- if you want to keep smoke artifacts, add `--keep-artifacts`

If the smoke test fails, fix that first. Do not move to the full run.

## 10. Run the Full EC2 Demo

This is the main test command:

```bash
python3 -m loadtest.ec2 run \
  --with-observability \
  --scenario loadtest/run-configs/public-s3-demo-5m-scaleout.json \
  --bucket "$S3_BUCKET" \
  --prefix "ec2-public-s3-demo-$(date -u +%Y%m%dT%H%M%SZ)"
```

Notes:

- leave off `--cleanup` if you want to inspect Grafana and local artifacts after
  the load finishes
- add `--cleanup` only when you want the run to stop observability and delete
  the run prefix immediately after completion
- `--with-observability` keeps the Grafana and Prometheus stack running after
  the traffic finishes

The run writes artifacts under:

- `loadtest/results/<run-id>/`

The runner also writes:

- `ec2-context.json`
- `ec2-report.json`

inside that run directory.

## 11. View Grafana

There are two supported access patterns.

### 11.1 Recommended: SSH tunnel

Keep the security group small and forward the ports through SSH from your
laptop:

```bash
ssh \
  -L 3000:127.0.0.1:3000 \
  -L 9090:127.0.0.1:9090 \
  ubuntu@<ec2-public-ip>
```

Then open:

- `http://127.0.0.1:3000`
- `http://127.0.0.1:9090`

If you changed the observability ports in `.env`, forward those instead.

### 11.2 Direct public Grafana

If you explicitly want Grafana public:

- make sure the instance has a public IPv4 or Elastic IP
- make sure the security group allows inbound TCP `3000` from the CIDR you chose
- browse to `http://<ec2-public-ip>:3000`

Current compose behavior:

- Grafana is published on the host port selected by
  `LLOG_OBSERVABILITY_HOST_GRAFANA_PORT`
- anonymous access is enabled
- the login form is disabled

Recommendation:

- make only Grafana public
- keep Prometheus private unless you have a specific reason to expose it

## 12. Report and Bundle the Run

After the run completes:

```bash
python3 -m loadtest.ec2 report latest
python3 -m loadtest.ec2 bundle latest
```

The report prints a concise JSON summary including:

- producer hammer `successful_mib_per_sec`, `latency_ms.p50`, `latency_ms.p95`, `latency_ms.p99`, and `peak_inflight`
- consumer hammer `successful_mib_per_sec`, `latency_ms.p50`, `latency_ms.p95`, `latency_ms.p99`, and `empty_response_count` when a consume hammer ran
- compactor status
- estimated S3 request cost
- estimated storage footprint
- captured EC2 metadata

The bundle command creates one `tar.gz` artifact bundle for the run directory.

If you need the exact run directory:

```bash
jq -r '.run_dir' loadtest/observability/runtime/state.json
```

## 13. Stop Observability and Clean Up

If you used `--with-observability` and did not pass `--cleanup`, stop the
observability stack explicitly:

```bash
python3 -m loadtest.quick_observability down
```

Then clean up the latest run's S3 prefix and local runtime state:

```bash
python3 -m loadtest.ec2 cleanup latest
```

Important behavior:

- cleanup is scoped to the recorded `LLOG_ROOT_PREFIX`
- cleanup uses the current boto3 credential chain, so the EC2 role must still be
  attached and usable
- cleanup does not delete the whole bucket unless you point multiple runs at the
  same prefix yourself

## 14. Tear Down AWS Resources

After you are done:

- terminate the EC2 instance
- release the Elastic IP if you allocated one and no longer need it
- remove or tighten the security group rule that exposed `3000`
- empty or delete the dedicated test bucket if you do not want to keep artifacts

This avoids surprise storage and public-IP charges.

## 15. Common Failure Modes

### 15.1 `Broken pipe` or `Connection reset by peer`

That is an SSH session problem, not usually a loadtest problem.

Fix:

- run everything inside `tmux`
- reconnect and reattach with `tmux attach -t llog-ec2`

### 15.2 Preflight says Docker is required

You used `--with-observability` but Docker is not installed or not usable by the
current user.

Fix:

- install `docker.io` and `docker-compose-v2`
- enable the Docker service
- add your user to the `docker` group
- start a new shell or run `newgrp docker`

### 15.3 Preflight says the Oxia launcher was not found

The harness could not find:

- `.cache/loadtest/bin/oxia`
- an `oxia` binary on `PATH`
- `./oxia-server` plus `go`

Fix:

- clone `https://github.com/oxia-db/oxia.git` into `./oxia-server`
- rerun `python3 -m loadtest.ec2 bootstrap`

### 15.4 S3 bucket access fails

Common causes:

- the IAM role is not attached to the instance
- the bucket policy blocks the role
- the bucket region and configured region do not match
- IMDS is disabled on the instance

Fix:

- confirm the instance profile is attached
- rerun preflight
- inspect `s3.resolved_region` in the preflight JSON

### 15.5 Grafana is unreachable on the public IP

Common causes:

- no public IPv4 or no Elastic IP
- subnet route table is not using an Internet Gateway
- security group does not allow inbound `3000`
- Docker or the observability stack is not actually running
- the chosen host port is not `3000`

Fix:

- confirm the EC2 public IP
- confirm the route table and security group
- check the preflight JSON port values
- rerun the load with `--with-observability`

## 16. Minimal Command Sequence

If the AWS side is ready and the host dependencies from section `4` are already
installed, these are the minimum commands on the instance:

```bash
cd ~
git clone https://github.com/stanislavkozlovski/diskless-python-kafka.git
cd ~/diskless-python-kafka
git clone https://github.com/oxia-db/oxia.git oxia-server

cat > .env <<'EOF'
S3_BUCKET=replace-with-your-bucket
AWS_REGION=replace-with-your-region
LLOG_OBSERVABILITY_HOST_GRAFANA_PORT=3000
LLOG_OBSERVABILITY_HOST_PROMETHEUS_PORT=9090
EOF

python3 -m loadtest.ec2 bootstrap
python3 -m loadtest.ec2 preflight \
  --with-observability \
  --scenario loadtest/run-configs/public-s3-demo-5m-scaleout.json \
  --bucket replace-with-your-bucket
python3 -m loadtest.ec2 smoke \
  --with-observability \
  --bucket replace-with-your-bucket
python3 -m loadtest.ec2 run \
  --with-observability \
  --scenario loadtest/run-configs/public-s3-demo-5m-scaleout.json \
  --bucket replace-with-your-bucket \
  --prefix "ec2-public-s3-demo-$(date -u +%Y%m%dT%H%M%SZ)"
python3 -m loadtest.ec2 report latest
python3 -m loadtest.ec2 bundle latest
python3 -m loadtest.quick_observability down
python3 -m loadtest.ec2 cleanup latest
```

## 17. References

- AWS internet gateway and public subnet routing: https://docs.aws.amazon.com/vpc/latest/userguide/VPC_Internet_Gateway.html
- AWS public IPv4 assignment on launch: https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/working-with-ip-addresses.html
- AWS subnet auto-assign public IPv4: https://docs.aws.amazon.com/en_en/vpc/latest/userguide/subnet-public-ip.html
- AWS security group rules: https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/security-group-rules.html
- AWS attach IAM role to instance: https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/attach-iam-role.html
- AWS Elastic IP association: https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/working-with-eips.html
- Grafana anonymous access: https://grafana.com/docs/grafana/latest/setup-grafana/configure-security/configure-authentication/anonymous-auth/
- Grafana disable login form: https://grafana.com/docs/grafana/latest/setup-grafana/configure-security/configure-authentication/grafana/
