"""Check code-owned model metadata without a dbt runtime or database."""
from pathlib import Path
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[2]


def check_model_metadata(case, model):
    config = model.get('config', {})
    case.assertIs(config.get('contract', {}).get('enforced'), True, model['name'])
    meta = config.get('meta', {})
    case.assertIn(meta.get('role'), {'dimension', 'fact', 'mart'}, model['name'])
    check_no_ownership(case, model)


def check_no_ownership(case, value):
    if isinstance(value, dict):
        meta = value.get('meta', {})
        for key in ('owner', 'owners'):
            case.assertNotIn(key, meta, '오너십은 카탈로그에서 관리한다')
        for child in value.values():
            check_no_ownership(case, child)
    elif isinstance(value, list):
        for child in value:
            check_no_ownership(case, child)


def load_models(directory):
    return [model for path in sorted(directory.rglob('*.yml'))
            for model in (yaml.safe_load(path.read_text()) or {}).get('models', [])]


class DbtGovernanceTests(unittest.TestCase):
    def test_every_model_has_contract_role_without_ownership(self):
        directory = ROOT / 'dbt/models'
        models = load_models(directory)
        names = [model['name'] for model in models]
        sql_names = {path.stem for path in directory.rglob('*.sql')}
        self.assertTrue(sql_names)
        self.assertEqual(len(names), len(set(names)))
        self.assertEqual(set(names), sql_names, 'Every SQL model needs YAML metadata')
        for model in models:
            with self.subTest(model=model['name']):
                check_model_metadata(self, model)

    def test_dbt_metadata_has_no_ownership(self):
        for path in sorted((ROOT / 'dbt').rglob('*.yml')):
            with self.subTest(path=path):
                check_no_ownership(self, yaml.safe_load(path.read_text()))

    def test_current_state_sources_have_pipeline_provenance(self):
        sources = yaml.safe_load((ROOT / 'dbt/models/sources.yml').read_text())['sources']
        silver = next(source for source in sources if source['name'] == 'silver')
        for table in silver['tables']:
            with self.subTest(table=table['name']):
                meta = table['config']['meta']
                self.assertEqual(meta['role'], 'internal')
                self.assertEqual(meta['created_by'], 'scripts/pipeline.py')
                self.assertIs(meta['built_by_dbt'], False)


if __name__ == '__main__':
    unittest.main()
