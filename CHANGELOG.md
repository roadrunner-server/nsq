# Changelog

## [6.0.3](https://github.com/roadrunner-server/nsq/compare/v6.0.2...v6.0.3) (2026-12-29)


### Miscellaneous Chores

* **deps:** update endure to v2.7.3 ([b82a78a](https://github.com/roadrunner-server/nsq/commit/b82a78a6b473791581c9aeb22c43403155792a65))

## 6.0.2 (2026-12-11)

### 🎯 Core

- 🐛 **OpenTelemetry trace headers**: Propagate NSQ job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, guard injection with `IsRecording()`, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #66](https://github.com/roadrunner-server/nsq/pull/66) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update OpenTelemetry packages to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate JSON encoding and decoding to `encoding/json/v2`. The encoder writes empty headers as JSON objects and rejects invalid UTF-8 strings. See [PR #55](https://github.com/roadrunner-server/nsq/pull/55).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, `go.yaml.in/yaml/v3` to `v3.0.6`, test suite RoadRunner dependencies (`goridge/v4` `v4.0.1`, `pool/v2` `v2.0.1`, `rpc/v6` `v6.0.1`, `jobs/v6` `v6.1.2`), and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`.
