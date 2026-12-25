# runtime

`docker buildx build --platform linux/amd64,linux/arm64 -f development/Dockerfile .` builds the development image: the
supervisor, Go 1.27, fnm, pnpm, and uv, on the runtime image. With `--target runtime` it builds the runtime image alone,
which is what an app runs on: Node 24, Python 3.13 and 3.15, and tini.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).

## License

Apache License 2.0, see `LICENSE` and `NOTICE`.
