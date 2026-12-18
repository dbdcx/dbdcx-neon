<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="misc/logo/banner-dark-theme.svg">
    <img src="misc/logo/banner-light-theme.svg" alt="dbdcx" width="180">
  </picture>
</p>
<p align="center"><strong>Neon</strong></p>

---

A [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension for Neon Postgres.
The table function `neon(sql, connection_string)` runs a read-only query over HTTP and supports query federation.
[Arguments and examples](docs/neon.md).

```sh
bazel build //:neon   # bazel-bin/neon.wasm
bazel test //...
```

`dbdcx.yaml` declares the extension. A tag `v<version>` publishes a signed release through the SDK workflow.
