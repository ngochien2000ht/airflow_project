import unittest
from unittest.mock import patch, MagicMock
from airflow.models import DagBag
from airflow.models.param import Param
from dags.Products.procurement_catalog import ProductProcessor, procurement_catalog_dag

class TestProcurementCatalog(unittest.TestCase):

    def setUp(self):
        self.dagbag = DagBag()

    def test_dag_loaded(self):
        dag = self.dagbag.get_dag(dag_id='procurement_catalog')
        self.assertIsNotNone(dag)
        self.assertEqual(dag.dag_id, 'procurement_catalog')

    def test_dag_params(self):
        dag = self.dagbag.get_dag(dag_id='procurement_catalog')
        self.assertIsInstance(dag.params['envs'], Param)
        self.assertIsInstance(dag.params['action'], Param)
        self.assertIsInstance(dag.params['custom_field'], Param)

    @patch('dags.Products.procurement_catalog.PostgresHook')
    def test_product_processor_execute_query(self, mock_postgres_hook):
        mock_cursor = MagicMock()
        mock_cursor.fetchall.return_value = [('result',)]
        mock_conn = MagicMock()
        mock_conn.__enter__.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor
        mock_postgres_hook.return_value.get_conn.return_value = mock_conn

        processor = ProductProcessor('test_conn')
        result = processor.execute_query('SELECT 1', fetch=True)

        self.assertEqual(result, [('result',)])
        mock_cursor.execute.assert_called_once_with('SELECT 1')

    @patch('dags.Products.procurement_catalog.ProductProcessor.execute_query')
    def test_check_data_input(self, mock_execute_query):
        mock_execute_query.return_value = []
        processor = ProductProcessor('test_conn')
        
        # This should not raise an exception
        processor.check_data_input()

        # Test with error condition
        mock_execute_query.return_value = [('variant1', 'org1')]
        with self.assertRaises(Exception):
            processor.check_data_input()

    @patch('dags.Products.procurement_catalog.ProductProcessor.execute_query')
    def test_release(self, mock_execute_query):
        mock_execute_query.side_effect = [
            [(5,)],  # count_check_data
            [('Done - data_release',)]  # give_data_into_queue
        ]
        
        processor = ProductProcessor('test_conn')
        
        kwargs = {
            'action': 'insert',
            'table_temp': 'temp_table',
            'schema_release': 'release_schema',
            'table_release': 'release_table',
            'loader_type_name': 'test-loader',
            'params': {'envs': ['qc']}
        }
        
        with patch('dags.Products.procurement_catalog.HotseaOperations') as mock_hotsea, \
             patch('dags.Products.procurement_catalog.BlueskyOperations') as mock_bluesky:
            
            processor.release(**kwargs)
            
            mock_hotsea.return_value.handle_data_loading.assert_called_once()
            mock_bluesky.return_value.wait_handle_loaded.assert_called_once()

    def test_branch_func(self):
        from dags.Products.procurement_catalog import branch_func
        
        context = {'params': {'custom_field': True}}
        self.assertEqual(branch_func(**context), 'custom_field_path_start')
        
        context = {'params': {'custom_field': False}}
        self.assertEqual(branch_func(**context), 'normal_path_start')

if __name__ == '__main__':
    unittest.main()
