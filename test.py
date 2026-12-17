def test_valid(cldf_dataset, cldf_sqlite_database, cldf_logger):
    assert cldf_dataset.validate(log=cldf_logger)
    assert cldf_sqlite_database


def test_dplace_check(cldf_dataset, cldf_logger):
    pass
