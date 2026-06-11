from setuptools import setup, find_packages

setup(
    name="andersen_ev",
    version="0.1.4-fixed",
    packages=find_packages(),
    package_data={
        'andersen_ev.schema': ['**/*.graphql'],
    },
    install_requires=[
        'pycognito',
        'botocore',
        'gql[all]',
        'requests-toolbelt',
    ],
    python_requires='>=3.7',
)
