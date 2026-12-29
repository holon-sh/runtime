# runtime

`runtime` provides the `holon-mcp-runtime` live development supervisor and the container base and toolchain images used to build and run Holon applications.

## Images

`images/Dockerfile` and `images/docker-bake.hcl` define seven container targets published under `ghcr.io/holon-sh`:

- `runtime-go`: `scratch` base with CA certificates, timezone data, `UID 10001`, and `tini-static` for static Go binaries.
- `runtime-node24`: Debian Bookworm slim base with the Node 24 binary and `tini-static`.
- `runtime-python3.13`, `runtime-python3.14`, and `runtime-python3.15`: Debian Bookworm slim bases with standalone CPython 3.13, 3.14, or 3.15 and `tini-static`.
- `dev-py-node`: Python 3.13, 3.14, and 3.15, `uv`, pre-baked `mypy`, Node 24, `npm`, `pnpm`, and `/holon-mcp-runtime`.
- `dev-go`: Go 1.27 with precompiled `linux/amd64` and `linux/arm64` standard library packages, Node 24, `npm`, `pnpm`, and `/holon-mcp-runtime`.

Build all seven targets locally for the host platform:

```sh
docker buildx bake -f images/docker-bake.hcl --load
```

Build only the production runtime bases or the toolchain images:

```sh
docker buildx bake -f images/docker-bake.hcl runtimes --load
docker buildx bake -f images/docker-bake.hcl toolchains --load
```

Set `PLATFORMS=linux/amd64,linux/arm64` to build multi-architecture images.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).

## License

Apache License 2.0, see `LICENSE` and `NOTICE`.
