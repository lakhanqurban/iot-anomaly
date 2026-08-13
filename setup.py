"""Setup file so DataflowRunner can archive and ship the local packages.

Usage:
    python -m beam.pipeline --mode=cloud --runner=DataflowRunner \
        --setup_file=setup.py ...
"""

from setuptools import find_packages, setup

setup(
    name="iot-sensor-dataflow",
    version="1.0.0",
    packages=find_packages(),
    install_requires=[],
    include_package_data=True,
)