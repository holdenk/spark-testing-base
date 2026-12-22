from setuptools import setup

setup(
    name='spark-testing-base',
    version='0.12.0',
    author='Holden Karau',
    author_email='holden@pigscanfly.ca',
    packages=['sparktestingbase', 'sparktestingbase.test'],
    url='https://github.com/holdenk/spark-testing-base',
    license='Apache-2.0',
    description='Spark testing for python',
    long_description=(
        'Base classes to use when writing tests with PySpark. See '
        'https://github.com/holdenk/spark-testing-base for documentation.'),
    long_description_content_type='text/plain',
    # The oldest Python that Spark 3.5 (our minimum Spark version) runs on.
    python_requires='>=3.8',
    install_requires=[
        'findspark',
        'pytest'
    ],
)
