variable "REGISTRY" {
  default = "ghcr.io/holon-sh"
}

variable "TAG" {
  default = "local"
}

variable "PLATFORMS" {
  default = ""
}

group "default" {
  targets = ["runtimes", "toolchains"]
}

group "runtimes" {
  targets = ["runtime-go", "runtime-node24", "runtime-python"]
}

group "toolchains" {
  targets = ["dev-py-node", "dev-go"]
}

target "_common" {
  context    = "."
  dockerfile = "images/Dockerfile"
  platforms  = PLATFORMS != "" ? split(",", PLATFORMS) : []
}

target "runtime-go" {
  inherits = ["_common"]
  target   = "runtime-go"
  tags     = ["${REGISTRY}/runtime-go:${TAG}"]
}

target "runtime-node24" {
  inherits = ["_common"]
  target   = "runtime-node24"
  tags     = ["${REGISTRY}/runtime-node24:${TAG}"]
}

target "runtime-python" {
  inherits = ["_common"]
  name     = "runtime-python${replace(py, ".", "-")}"
  matrix = {
    py = ["3.13", "3.14", "3.15"]
  }
  target = "runtime-python"
  args = {
    PYTHON_VERSION = py
  }
  tags = ["${REGISTRY}/runtime-python${py}:${TAG}"]
}

target "dev-py-node" {
  inherits = ["_common"]
  target   = "dev-py-node"
  tags     = ["${REGISTRY}/dev-py-node:${TAG}"]
}

target "dev-go" {
  inherits = ["_common"]
  target   = "dev-go"
  tags     = ["${REGISTRY}/dev-go:${TAG}"]
}
