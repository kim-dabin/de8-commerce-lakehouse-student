"""Check the light Compose overlay against compose.yaml without starting containers."""
from pathlib import Path
import json
import re
import shutil
import subprocess
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[2]
BASE = yaml.safe_load((ROOT / 'compose.yaml').read_text())
LIGHT = yaml.safe_load((ROOT / 'compose.light.yaml').read_text())
# The overlay may only lower memory; it must not change what runs or where it listens.
ALLOWED_KEYS = {'environment', 'mem_limit', 'volumes'}
MEMORY_KEYS = {'taskmanager.numberOfTaskSlots', 'jobmanager.memory.process.size',
               'taskmanager.memory.process.size', 'taskmanager.memory.managed.size'}
SPARK_MIN_HEAP = 450 * 2**20  # Spark refuses a driver heap below 1.5 x 300 MiB reserved memory.


def size(value):
    number, unit = re.fullmatch(r'(\d+)\s*([kmg]?)(?:i?b)?', str(value).lower()).groups()
    return int(number) * {'': 1, 'k': 2**10, 'm': 2**20, 'g': 2**30}[unit]


def flink_properties(service):
    text = service['environment']['FLINK_PROPERTIES']
    return dict(line.split(': ', 1) for line in text.splitlines() if line.strip())


def max_heap(options):
    return size(re.search(r'-Xmx(\S+)', options).group(1))


class LightOverlayTests(unittest.TestCase):
    def test_only_memory_settings_of_existing_services(self):
        for name, service in LIGHT['services'].items():
            with self.subTest(service=name):
                self.assertIn(name, BASE['services'])
                self.assertLessEqual(set(service), ALLOWED_KEYS)

    def test_every_default_service_has_a_memory_limit(self):
        default = {name for name, service in BASE['services'].items() if 'profiles' not in service}
        limited = {name for name, service in LIGHT['services'].items() if 'mem_limit' in service}
        self.assertEqual(default, limited)

    def test_flink_keeps_everything_but_memory_and_slots(self):
        base = flink_properties(BASE['services']['jobmanager'])
        for name in ('jobmanager', 'taskmanager'):
            with self.subTest(service=name):
                light = flink_properties(LIGHT['services'][name])
                self.assertEqual({k: v for k, v in light.items() if k not in MEMORY_KEYS},
                                 {k: v for k, v in base.items() if k not in MEMORY_KEYS})

    def test_slots_cover_the_submitted_jobs(self):
        light = flink_properties(LIGHT['services']['taskmanager'])
        template = (ROOT / 'flink/ingest.sql.template').read_text()
        jobs = template.count('EXECUTE STATEMENT SET')
        parallelism = int(re.search(r"'parallelism\.default' = '(\d+)'", template).group(1))
        self.assertEqual(int(light['parallelism.default']), parallelism)
        self.assertGreaterEqual(int(light['taskmanager.numberOfTaskSlots']), jobs * parallelism)

    def test_processes_fit_their_limits_and_are_lighter(self):
        light, base = LIGHT['services'], BASE['services']
        flink_light = flink_properties(light['taskmanager'])
        flink_base = flink_properties(base['taskmanager'])
        for name in ('jobmanager', 'taskmanager'):
            with self.subTest(service=name):
                process = size(flink_light[f'{name}.memory.process.size'])
                self.assertLess(process, size(light[name]['mem_limit']))
                self.assertLess(process, size(flink_base[f'{name}.memory.process.size']))
        for name, key in (('kafka', 'KAFKA_HEAP_OPTS'), ('connect', 'HEAP_OPTS')):
            with self.subTest(service=name):
                heap = max_heap(light[name]['environment'][key])
                self.assertLess(heap, size(light[name]['mem_limit']))
                self.assertLess(heap, max_heap(base[name]['environment'][key]))
        driver = size(light['spark']['environment']['SPARK_DRIVER_MEMORY'])
        self.assertGreaterEqual(driver, SPARK_MIN_HEAP)
        self.assertLess(driver, size(light['spark']['mem_limit']))

    def test_spark_script_reads_driver_memory_with_unchanged_default(self):
        script = (ROOT / 'spark/start-thrift.sh').read_text()
        self.assertIn('--driver-memory "${SPARK_DRIVER_MEMORY:-1536m}"', script)
        self.assertNotIn('SPARK_DRIVER_MEMORY', json.dumps(BASE))

    @unittest.skipUnless(shutil.which('docker'), 'docker CLI is not installed')
    def test_compose_merges_without_changing_images_or_ports(self):
        def config(*files):
            args = ['docker', 'compose', '--project-directory', str(ROOT)]
            for file in files:
                args += ['-f', str(ROOT / file)]
            result = subprocess.run(args + ['config', '--format', 'json'],
                                    capture_output=True, text=True, check=True, timeout=120)
            return json.loads(result.stdout)['services']
        base = config('compose.yaml')
        merged = config('compose.yaml', 'compose.light.yaml')
        self.assertEqual(set(merged), set(base))
        for name, service in merged.items():
            with self.subTest(service=name):
                for key in ('image', 'build', 'command', 'entrypoint', 'ports', 'depends_on'):
                    self.assertEqual(service.get(key), base[name].get(key))
                self.assertIn('mem_limit', service)


if __name__ == '__main__':
    unittest.main()
