import csv

import pytest

from tests.experiment.collectors.coverage import measurement_coverage


def write_samples(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(('t_s', 'service', 'cpu_cores', 'error'))
        writer.writerows(rows)


def test_coverage_counts_complete_instants_not_rows(tmp_path):
    path = tmp_path / 'docker_stats.csv'
    write_samples(path, [(1, 'app', 1, ''), (1, 'db', 1, ''),
                         (3, 'app', 1, ''), (5, 'app', 1, ''), (5, 'db', 0, ''),
                         (7, '', '', 'timeout'), (9, 'app', 0, ''), (9, 'db', 0, ''),
                         (10, 'app', 1, ''), (10, 'db', 1, '')])
    report = measurement_coverage(path, 0, 10, 'service', {'app', 'db'}, ('cpu_cores',))
    assert report['measurement_samples'] == 5
    assert report['complete_samples'] == 3
    assert report['incomplete_samples'] == 2
    assert report['max_gap_s'] == 4


@pytest.mark.parametrize('value', ['', 'nan', 'inf', '-1'])
def test_unavailable_metrics_not_complete(tmp_path, value):
    path = tmp_path / 'docker_stats.csv'
    write_samples(path, [(2, 'app', value, '')])
    report = measurement_coverage(path, 0, 10, 'service', {'app'}, ('cpu_cores',))
    assert report['complete_samples'] == 0
    assert report['max_gap_s'] == 10


def test_duplicate_service_not_complete(tmp_path):
    path = tmp_path / 'docker_stats.csv'
    write_samples(path, [(2, 'app', 0, ''), (2, 'app', 1, '')])
    report = measurement_coverage(path, 0, 10, 'service', {'app'}, ('cpu_cores',))
    assert report['complete_samples'] == 0
