# jms-email-consumer-rs contributor guide

Email consumer of the Awesome Testing shop (Artemis queue to SMTP). Use English for everything
in this repository.

## Verification

Run all three before finishing any change and before every commit (rustup toolchain from
`rust-toolchain.toml`; Homebrew's `rust` ignores it: `PATH=/opt/homebrew/opt/rustup/bin:$PATH`):

```bash
cargo fmt --all
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

The broker tests use `TEST_BROKER_URL` (`amqp://host:port`, user and password `admin`) when set;
otherwise they start a throwaway Artemis container (random local port, removed when the tests
exit). Without Docker they fail when `CI` is set and print `SKIPPED:` and pass locally.
`cargo deny check` covers advisories and licences (CI runs it too).

After changing the Dockerfile or runtime behaviour, build the image and run
`scripts/container-smoke.sh` (and `SMOKE_ECS=true scripts/container-smoke.sh`).

## Behaviour contract

- Producers and operators rely on: the queue, the `_awesome_` type ids, the JSON binding rules,
  unchanged subject and text, seven deliveries one second apart before `DLQ`, the environment
  variables, port 4002 and the health endpoint. Change them only deliberately and document the
  change in README.md.
- There is no mutation testing: the Rust tests, the container smoke script, the e2e suite and the
  course gate are the safety net. Add tests with every change.
