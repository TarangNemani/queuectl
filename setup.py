from setuptools import find_packages, setup

setup(
    name="queuectl",
    version="0.1.0",
    description="A CLI-based background job queue system with retries, backoff, and a DLQ.",
    packages=find_packages(exclude=["tests"]),
    install_requires=["click>=8.0", "filelock>=3.0"],
    entry_points={
        "console_scripts": [
            "queuectl=queuectl.cli:main",
        ],
    },
    python_requires=">=3.8",
)
