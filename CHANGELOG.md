# Changelog

## [6.0.2](https://github.com/roadrunner-server/nsq/compare/v6.0.1...v6.0.2) (2026-12-10)


### Bug Fixes

* **otel:** propagate trace headers case-insensitively and use noop fallback ([#66](https://github.com/roadrunner-server/nsq/issues/66)) ([d5546a3](https://github.com/roadrunner-server/nsq/commit/d5546a3c573f715b0c1a0caa6688cd1f590b8505))

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate JSON encoding and decoding to `encoding/json/v2`. The encoder writes empty headers as JSON objects and rejects invalid UTF-8 strings. See [PR #55](https://github.com/roadrunner-server/nsq/pull/55).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, `go.yaml.in/yaml/v3` to `v3.0.6`, test suite RoadRunner dependencies (`goridge/v4` `v4.0.1`, `pool/v2` `v2.0.1`, `rpc/v6` `v6.0.1`, `jobs/v6` `v6.1.2`), and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`.
