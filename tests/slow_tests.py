def pytest_addoption(parser):
    parser.addoption('--runslow',
                     action='store_true',
                     default=False,
                     help='also run the slow tests, the ones that restart the '
                     'job or the whole platform')


def pytest_configure(config):
    config.addinivalue_line(
        'markers', 'slow: restarts the job or the platform; run with --runslow')


def pytest_collection_modifyitems(config, items):
    if config.getoption('--runslow'):
        return
    kept = [item for item in items if 'slow' not in item.keywords]
    deselected = [item for item in items if 'slow' in item.keywords]
    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = kept
