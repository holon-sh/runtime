# runtime

`docker buildx build --platform linux/amd64,linux/arm64 -f development/Dockerfile .` builds the development image: the
supervisor, Go 1.27, Node 24, pnpm, Python 3.13, uv, tini, and embedded production base layers (Debian Bookworm slim,
Node 24, and Python 3.13) that `/.holon/build` composes into minimal production images.

## Community

Ask questions and share what you're building on the [Holon Discord](https://discord.gg/jXExyBdy).

## License

Apache License 2.0, see `LICENSE` and `NOTICE`.
