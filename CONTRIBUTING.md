# Contributing

## Getting started with development

### Setup

There are several ways to create your isolated environment. This is the default method.

Run the following in a terminal:

```
# Clone the repository
git clone https://github.com/callowayproject/psmq.git

# Enter the repository
cd psmq

# Create a virtual environment with the development requirements. It needs https://docs.astral.sh/uv/
uv sync --all-extras
```

### Run tests

Tests need a Redis server of version 7 or later. They erase the database that the URL names, and all functions on that server:
```
PSMQ_TEST_REDIS_URL=redis://localhost:6379/15 uv run pytest
```

## Install Pre-commit Hooks


Pre-commit hooks are scripts that run every time you make a commit. If any of the scripts fail, it stops the commit. You can see a listing of the checks in the ``.pre-commit-config.yaml`` file.

```
pre-commit install
```
