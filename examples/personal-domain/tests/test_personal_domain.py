"""Validate example drift and SQL calculations without claiming CDC execution."""
import ast
import json
from pathlib import Path
import re
import sqlite3
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
EXAMPLE = ROOT / 'examples/personal-domain'
sys.path.insert(0, str(ROOT))
from scripts.tests.test_dbt_governance import check_model_metadata, check_no_ownership, load_models
import yaml


def bronze_definitions(text):
    matches = re.findall(
        r'CREATE TABLE IF NOT EXISTS lake\.bronze\.(\w+)\s*\((.*?)\)\s*WITH\s*\((.*?)\);',
        text, re.S)
    return {name: (re.sub(r'\s+', '', columns).lower(),
                   dict(re.findall(r"'([^']+)'\s*=\s*'([^']+)'", properties)))
            for name, columns, properties in matches}


def render(sql):
    sql = re.sub(r"\{\{\s*source\('silver',\s*'(\w+)'\)\s*\}\}", r'silver_\1', sql)
    return re.sub(r"\{\{\s*ref\('(\w+)'\)\s*\}\}", r'\1', sql)


class ExampleConsistencyTests(unittest.TestCase):
    def test_documented_connection_anchors_exist_in_common_files(self):
        points = json.loads((EXAMPLE / 'connection-anchors.json').read_text())
        self.assertEqual(len(points), 7)
        checklist = (EXAMPLE / 'CHECKLIST.md').read_text()
        for point in points:
            self.assertTrue((EXAMPLE / point['fragment']).exists())
            for anchor in point['anchors']:
                with self.subTest(point=point['point'], anchor=anchor):
                    self.assertIn(anchor['search'], (ROOT / anchor['path']).read_text(),
                                  'Common code changed: review this example connection')
                    self.assertIn(anchor['search'], checklist)

    def test_bronze_columns_and_properties_match_every_common_table(self):
        common = bronze_definitions((ROOT / 'flink/ingest.sql.template').read_text())
        example = bronze_definitions((EXAMPLE / '03-flink-bronze.sql').read_text())
        self.assertEqual(set(common), {'orders', 'payments', 'refunds'})
        self.assertEqual(set(example), {'products', 'price_offers'})
        for table, definition in example.items():
            for common_table, common_definition in common.items():
                with self.subTest(table=table, common=common_table):
                    self.assertEqual(definition, common_definition)

    def test_table_names_and_business_keys_are_connected_across_fragments(self):
        fragment = (EXAMPLE / '04-silver-models.py').read_text()
        models = ast.literal_eval(ast.parse(fragment).body[0].value)
        source = yaml.safe_load((EXAMPLE / '05-dbt/sources-additions.yml').read_text())
        tables = source['sources'][0]['tables']
        self.assertEqual(set(models), {t['name'] for t in tables})
        flink = (EXAMPLE / '03-flink-bronze.sql').read_text()
        source_sql = (EXAMPLE / '01-source-tables.sql').read_text()
        connector = (EXAMPLE / '02-connector-topics.txt').read_text()
        for table, (key, fields) in models.items():
            with self.subTest(table=table):
                self.assertIn(f'CREATE TABLE {table} (', source_sql)
                self.assertIn(f'{key} text PRIMARY KEY', source_sql)
                self.assertIn(f'ALTER TABLE {table} REPLICA IDENTITY FULL;', source_sql)
                self.assertIn(key, fields)
                self.assertIn(f'public.{table}', connector)
                self.assertIn(f'INSERT INTO lake.bronze.{table}', flink)
                self.assertIn(f"topic = 'cdc.public.{table}'", flink)
                self.assertRegex(flink, rf'topic-pattern.*\|{table}[|)]')
        self.assertIn('products, price_offers;', source_sql)
        self.assertEqual(models['price_offers'][1]['price'], 'BIGINT')

    def test_composite_key_example_is_connected_across_its_fragments(self):
        folder = EXAMPLE / 'composite-key'
        models = ast.literal_eval(ast.parse((folder / '04-silver-models.py').read_text()).body[0].value)
        self.assertEqual(models['seller_stock'][0], ('seller_id', 'product_id'))
        self.assertTrue(set(models['seller_stock'][0]) <= set(models['seller_stock'][1]))
        self.assertNotIn('seller_stock', (ROOT / 'scripts/pipeline.py').read_text())
        source_sql = (folder / '01-source-table.sql').read_text()
        self.assertIn('PRIMARY KEY (seller_id, product_id)', source_sql)
        self.assertIn('ALTER TABLE seller_stock REPLICA IDENTITY FULL;', source_sql)
        self.assertIn('ALTER PUBLICATION cdc_lab ADD TABLE seller_stock;', source_sql)
        connector = (folder / '02-connector-topics.txt').read_text()
        self.assertIn('public.products,public.price_offers,public.seller_stock"', connector)
        self.assertIn('for table in orders payments refunds products price_offers seller_stock; do', connector)
        flink = (folder / '03-flink-bronze.sql').read_text()
        common = bronze_definitions((ROOT / 'flink/ingest.sql.template').read_text())
        self.assertEqual(bronze_definitions(flink), {'seller_stock': common['orders']})
        self.assertIn("topic = 'cdc.public.seller_stock'", flink)
        self.assertRegex(flink, r'topic-pattern.*\|price_offers\|seller_stock\)')
        for name in ('05-create.sql', '06-update.sql', '07-delete.sql'):
            with self.subTest(name=name):
                sql = re.sub(r'--[^\n]*', '', (folder / name).read_text())
                changes = [s.strip() for s in sql.split(';') if s.strip() and not s.strip().startswith('SELECT')]
                self.assertEqual(len(changes), 1)
                self.assertRegex(changes[0], r'^(INSERT INTO|UPDATE|DELETE FROM) seller_stock\b')
        readme = (folder / 'README.md').read_text()
        for name in ('01-source-table.sql', '02-connector-topics.txt', '03-flink-bronze.sql', '04-silver-models.py',
                     '05-create.sql', '06-update.sql', '07-delete.sql'):
            self.assertIn(f']({name})', readme)

    def test_example_dbt_metadata_has_no_ownership(self):
        for path in sorted((EXAMPLE / '05-dbt').rglob('*.yml')):
            with self.subTest(path=path):
                check_no_ownership(self, yaml.safe_load(path.read_text()))

    def test_example_model_yml_uses_the_same_governance_rule(self):
        directory = EXAMPLE / '05-dbt/models'
        models = load_models(directory)
        names = [model['name'] for model in models]
        self.assertEqual(set(names), {p.stem for p in directory.rglob('*.sql')})
        self.assertEqual(len(names), 3)
        for model in models:
            with self.subTest(model=model['name']):
                check_model_metadata(self, model)
        source = yaml.safe_load((EXAMPLE / '05-dbt/sources-additions.yml').read_text())
        for table in source['sources'][0]['tables']:
            self.assertEqual(table['config']['meta'], {
                'role': 'internal', 'created_by': 'scripts/pipeline.py', 'built_by_dbt': False})


class PriceCalculationTests(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(':memory:')
        self.addCleanup(self.conn.close)
        ddl = (EXAMPLE / '01-source-tables.sql').read_text().split('ALTER TABLE')[0]
        self.conn.executescript(ddl)
        self.conn.executescript((EXAMPLE / '06-seed-create.sql').read_text())
        self.conn.executescript('''
          CREATE TABLE silver_products (product_id TEXT PRIMARY KEY, product_name TEXT, is_deleted BOOLEAN);
          CREATE TABLE silver_price_offers (offer_id TEXT PRIMARY KEY, product_id TEXT,
            seller_id TEXT, price BIGINT, status TEXT, is_deleted BOOLEAN);
        ''')

    def build(self):
        # Simulate the current-state input only, not the production CDC MERGE.
        for table, key in [('products', 'product_id'), ('price_offers', 'offer_id')]:
            self.conn.execute(f'UPDATE silver_{table} SET is_deleted=true')
            for row in self.conn.execute(f'SELECT * FROM {table}').fetchall():
                self.conn.execute(f'DELETE FROM silver_{table} WHERE {key}=?', (row[0],))
                marks = ','.join('?' for _ in row)
                self.conn.execute(f'INSERT INTO silver_{table} VALUES ({marks}, false)', row)
        for name, layer in [('dim_product', 'silver'), ('fct_price_offer', 'silver'),
                            ('mart_product_lowest_price', 'gold')]:
            self.conn.execute(f'DROP TABLE IF EXISTS {name}')
            sql = (EXAMPLE / f'05-dbt/models/{layer}/{name}.sql').read_text()
            self.conn.execute(f'CREATE TABLE {name} AS ' + render(sql))

    def failures(self):
        sql = (EXAMPLE / '05-dbt/tests/product_lowest_price_matches_source.sql').read_text()
        return self.conn.execute(render(sql)).fetchall()

    def test_real_fragment_dml_and_model_sql_at_every_stage(self):
        changes = re.findall(r'^(?:UPDATE|DELETE)[^;]+;',
                             (EXAMPLE / '07-change-scenarios.sql').read_text(), re.M)
        self.assertEqual(len(changes), 3)
        expectations = [(3, 3, 10000, 3), (3, 3, 9000, 3),
                        (3, 3, 12000, 2), (2, 2, 14000, 1)]
        for stage, (source_rows, fact_rows, minimum, active) in enumerate(expectations):
            with self.subTest(stage=stage):
                if stage:
                    self.conn.execute(changes[stage - 1])
                self.build()
                self.assertEqual(self.conn.execute('SELECT count(*) FROM price_offers').fetchone()[0], source_rows)
                self.assertEqual(self.conn.execute('SELECT count(*) FROM silver_price_offers').fetchone()[0], 3)
                self.assertEqual(self.conn.execute('SELECT count(*) FROM fct_price_offer').fetchone()[0], fact_rows)
                self.assertEqual(self.conn.execute('SELECT * FROM mart_product_lowest_price ORDER BY product_id').fetchall(),
                                 [('PD-001', minimum, active), ('PD-002', None, 0)])
                self.assertEqual(self.failures(), [])
        self.assertEqual(self.conn.execute("SELECT is_deleted FROM silver_price_offers WHERE offer_id='OF-002'").fetchone(), (1,))
        self.conn.execute("UPDATE price_offers SET status='stopped' WHERE offer_id='OF-003'")
        self.build()
        self.assertEqual(self.conn.execute("SELECT lowest_price, active_offer_count FROM mart_product_lowest_price WHERE product_id='PD-001'").fetchone(), (None, 0))
        self.assertEqual(self.failures(), [])

    def test_singular_test_rejects_wrong_missing_extra_and_null_metrics(self):
        for mutation in [
            "UPDATE mart_product_lowest_price SET lowest_price=999 WHERE product_id='PD-001'",
            "UPDATE mart_product_lowest_price SET lowest_price=null WHERE product_id='PD-001'",
            "UPDATE mart_product_lowest_price SET active_offer_count=null WHERE product_id='PD-001'",
            "UPDATE mart_product_lowest_price SET active_offer_count=9 WHERE product_id='PD-001'",
            "UPDATE mart_product_lowest_price SET lowest_price=1 WHERE product_id='PD-002'",
            "DELETE FROM mart_product_lowest_price WHERE product_id='PD-002'",
            "INSERT INTO mart_product_lowest_price VALUES ('EXTRA', 1, 1)",
        ]:
            with self.subTest(mutation=mutation):
                self.build()
                self.conn.execute(mutation)
                self.assertTrue(self.failures())


if __name__ == '__main__':
    unittest.main()
