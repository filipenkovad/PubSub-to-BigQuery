"""
Setup file for packaging the pipeline code for Dataflow workers.

This enables Dataflow workers to import the custom source code.
"""

import setuptools

setuptools.setup(
    name='pubsub-to-bigquery-pipeline',
    version='1.0.0',
    description='Dataflow pipeline for processing Pub/Sub events to BigQuery and GCS',
    author='Senior Data Engineer',
    packages=setuptools.find_packages(),
    install_requires=[
        'apache-beam[gcp]==2.54.0',
        'google-cloud-pubsub==2.20.0',
        'google-cloud-bigquery==3.14.1',
        'google-cloud-storage==2.14.0',
        'python-dateutil==2.8.2',
        'pytz==2024.1',
    ],
    python_requires='>=3.9',
)
