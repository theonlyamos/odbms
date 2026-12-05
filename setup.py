from setuptools import setup, find_packages

VERSION = '0.6.1'

with open('README.md', 'rt', encoding='utf-8') as file:
    description = file.read()

setup(
    name='odbms',
    version=VERSION,
    author='Amos Amissah',
    author_email='theonlyamos@gmail.com',
    description='Async ORM/ODM for SQLite, PostgreSQL, MySQL and MongoDB',
    long_description=description,
    long_description_content_type="text/markdown",
    packages=find_packages(exclude=['tests', 'tests.*']),
    include_package_data=True,
    license='MIT',
    python_requires='>=3.11',
    install_requires=[
        'pydantic>=2.11',
        'inflect>=7.0',
        'pymongo>=4.13',          # native asyncio API (Motor is deprecated)
        'asyncpg>=0.30',          # works with every asyncio loop, including Windows' default
        'aiomysql>=0.2.0',
        'PyMySQL[rsa]>=1.1',      # rsa: caching_sha2_password, MySQL 8.4+/9.x default auth
    ],
    extras_require={
        'test': ['pytest>=8', 'pytest-asyncio>=1.0'],
    },
    keywords='orm odm async asyncio sqlite postgresql mysql mongodb pydantic',
    project_urls={
        'Source': 'https://github.com/theonlyamos/odbms/',
        'Tracker': 'https://github.com/theonlyamos/odbms/issues',
    },
    classifiers=[
        'Development Status :: 4 - Beta',
        'Intended Audience :: Developers',
        'Framework :: AsyncIO',
        'Topic :: Database',
        'Programming Language :: Python :: 3',
        'Programming Language :: Python :: 3.11',
        'Programming Language :: Python :: 3.12',
        'Programming Language :: Python :: 3.13',
        'Programming Language :: Python :: 3.14',
    ],
    entry_points={
        'console_scripts': [
            'odbms=odbms.cli:main',
        ],
    },
)
