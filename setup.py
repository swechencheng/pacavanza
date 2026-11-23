import setuptools

setuptools.setup(
    name="pacavanza",
    version="0.1.0",
    packages=setuptools.find_packages(),
    install_requires=[
        "pandas==3.0.3",
        "numpy==2.4.6",
        "avanza-api @ git+https://github.com/Qluxzz/avanza.git",
        "curl_cffi==0.15.0",
        "TA-Lib==0.6.8",
        "redis==8.0.0",
        "fastapi==0.137.1",
        "uvicorn==0.49.0",
        "websockets==17.4",
        "aiohttp==3.14.1",
        "ib-async==2.1.0",
        "mplfinance==0.12.10b0",
        "six==1.17.0",
    ],
    entry_points={
        "console_scripts": ["run-pacavanza = pacavanza.daemon_controller:main"]
    },
)
