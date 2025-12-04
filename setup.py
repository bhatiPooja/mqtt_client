from setuptools import setup, find_packages

setup(
    name="mqtt_lib",  # The package name used for pip install
    version="0.1.0",
    description="MQTT client library for publishing, consuming, and creating JSON messages with schema validation",
    author="Your Name",
    author_email="your.email@example.com",
    url="https://github.com/yourusername/mqtt_lib",  # Optional repo URL
    packages=find_packages(),  # Automatically find packages in the directory
    include_package_data=True,  # Include schema.json and other files in the package
    install_requires=[
        "paho-mqtt>=1.6.1",
        "jsonschema>=4.18.0"
    ],
    python_requires=">=3.9",  # Your python version requirement
    classifiers=[
        "Programming Language :: Python :: 3",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
    ],
    entry_points={  # Optional, for command-line tools
        'console_scripts': [
            # "mqtt-publish=mqtt_lib.publisher:main",
            # "mqtt-consume=mqtt_lib.consumer:main"
        ]
    },
)
