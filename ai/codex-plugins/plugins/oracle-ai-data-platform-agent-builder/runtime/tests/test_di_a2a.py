"""Native DI reads use the compute signer and trusted primary caller unchanged."""
from contextlib import contextmanager
import base64
import importlib.util
import json
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
from urllib.parse import urlsplit
import unittest
from unittest.mock import Mock, patch

spec=importlib.util.spec_from_file_location('public_plugin_di_a2a_tests',Path(__file__).resolve().parents[1]/'di_a2a.py')
di_a2a=importlib.util.module_from_spec(spec)
spec.loader.exec_module(di_a2a)

ENDPOINT='https://example.oci.oc-test.com/20240831/dataLakes/fixture-lake/workspaces/fixture-workspace/deepinsights/agents/fixture/a2a/chat'
PACKET={'jsonrpc':'2.0','id':'fixture-request','method':'message/send','params':{'message':{'parts':[{'kind':'text','text':'bounded fixture query'}]}}}


@contextmanager
def runtime(context=SimpleNamespace(dh_user_principal='effective-primary-canary',caller_dh_user_principal='signed-invoking-user-canary'),status=200,error=None,signer_error=None,error_body=None):
    signed=[];calls=[]
    signer=Mock(side_effect=lambda request:signed.append(dict(request.headers)) or request)
    factory=Mock(side_effect=signer_error,return_value=signer)
    delegated=Mock(side_effect=lambda request:signed.append(dict(request.headers)) or request)
    remote=Mock(return_value=delegated)
    class Response:
        status_code=status
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def iter_content(self,size):yield json.dumps(error_body if error_body is not None else {'result':{'fixture':True}}).encode()
    class Session:
        def request(self,method,endpoint,**kwargs):
            calls.append((method,endpoint,kwargs))
            if error:raise error
            kwargs['auth'](SimpleNamespace(headers=kwargs['headers']))
            return Response()
        close=Mock()
    session=Session();session_factory=Mock(return_value=session)
    modules={name:ModuleType(name) for name in (
        'aidputils','aidputils.agents','aidputils.agents.auth','aidputils.agents.auth.util',
        'aidputils.agents.auth.signer','aidputils.agents.auth.signer.custom_remote_signer')}
    modules['aidputils.agents.auth.util'].auth_utils=SimpleNamespace(get_auth_context=lambda:context,
        resolve_workspace_key=lambda:'fixture-workspace',
        get_lakeproxy_endpoint=lambda lake:'https://managed.oci.oc-test.com/dataLakes/'+lake)
    modules['aidputils.agents.auth.signer.custom_remote_signer'].CustomRemoteSigner=remote
    modules['requests']=SimpleNamespace(Session=session_factory)
    modules['oci']=SimpleNamespace(auth=SimpleNamespace(signers=SimpleNamespace(get_resource_principals_signer=factory)))
    with patch.dict(sys.modules,modules),patch.dict('os.environ',{'DATALAKE_ID':'fixture-lake'}):
        yield SimpleNamespace(factory=factory,signer=signer,remote=remote,delegated=delegated,calls=calls,signed=signed,
            session=session,session_factory=session_factory)


class NativeDiTransportTests(unittest.TestCase):
    def test_compute_rp_and_effective_primary_are_used_without_substituting_chat_caller(self):
        original=json.loads(json.dumps(PACKET))
        with runtime() as r:
            code,body=di_a2a.native_send('POST',ENDPOINT,PACKET)
            self.assertEqual((code,body),(200,{'result':{'fixture':True}}))
            r.factory.assert_called_once_with();r.remote.assert_not_called()
            self.assertEqual(('POST','https://managed.oci.oc-test.com/dataLakes/fixture-lake'+urlsplit(ENDPOINT).path),r.calls[0][:2])
            kwargs=r.calls[0][2]
            self.assertIs(kwargs['auth'],r.signer)
            self.assertEqual(kwargs['headers'],{'accept':'application/json','x-aidp-source':'compute',
                'dh-user-principal':'effective-primary-canary'})
            self.assertEqual(r.signed,[kwargs['headers']])
            self.assertNotIn('caller-dh-user-principal',kwargs['headers'])
            self.assertIs(kwargs['json'],PACKET)
            self.assertEqual(PACKET,original)
            self.assertFalse(kwargs['allow_redirects']);self.assertTrue(kwargs['stream'])
            self.assertEqual(kwargs['timeout'],(10,120))
            r.session.close.assert_called_once()

    def test_missing_primary_context_fails_before_constructing_http_or_signer(self):
        for context in (None,SimpleNamespace(dh_user_principal=None),SimpleNamespace(dh_user_principal=''),
                        SimpleNamespace(dh_user_principal=None,caller_dh_user_principal='signed-invoking-user-canary')):
            with self.subTest(context_type=type(context).__name__),runtime(context=context) as r:
                with self.assertRaisesRegex(ValueError,'Delegated user identity is unavailable'):
                    di_a2a.native_send('POST',ENDPOINT,PACKET)
                self.assertEqual(r.calls,[]);r.factory.assert_not_called();r.session_factory.assert_not_called()

    def test_full_result_get_uses_the_same_effective_identity_and_compute_signer(self):
        endpoint=ENDPOINT.removesuffix('/agents/fixture/a2a/chat')+'/cache/df_fixture'
        with runtime() as r:
            di_a2a.native_send('GET',endpoint,None)
            method,url,kwargs=r.calls[0]
            self.assertEqual(('GET','https://managed.oci.oc-test.com/dataLakes/fixture-lake'+urlsplit(endpoint).path),(method,url));self.assertIsNone(kwargs['json'])
            self.assertEqual('effective-primary-canary',kwargs['headers']['dh-user-principal'])
            self.assertIs(kwargs['auth'],r.signer);self.assertFalse(kwargs['allow_redirects'])
            r.factory.assert_called_once_with();r.remote.assert_not_called()

    def test_native_cache_route_rejects_untrusted_sdk_origin_or_lake_before_signing(self):
        invalid_origins=('http://managed.oci.oc-test.com/dataLakes/fixture-lake',
                'https://attacker.example/dataLakes/fixture-lake',
                r'https://attacker.example\.oraclecloud.com/dataLakes/fixture-lake',
                'https://managed.oci.oc-test.com/dataLakes/other/dataLakes/fixture-lake',
                'https://managed.oci.oc-test.com/\ndataLakes/fixture-lake',
                'https://managed.oci.oc-test.com/dataLakes/other',
                'https://managed.oci.oc-test.com/dataLakes/fixture-lake?other=target',
                'https://user:secret@managed.oci.oc-test.com/dataLakes/fixture-lake')
        for method,endpoint,packet in [('GET',ENDPOINT.removesuffix('/agents/fixture/a2a/chat')+'/cache/df_fixture',None),
                                       ('POST',ENDPOINT,PACKET)]:
            for managed in invalid_origins:
                with self.subTest(method=method,managed=managed),runtime() as r:
                    from aidputils.agents.auth.util import auth_utils
                    auth_utils.get_lakeproxy_endpoint=lambda lake:managed
                    with self.assertRaisesRegex(ValueError,'trusted lake scope'):
                        di_a2a.native_send(method,endpoint,packet)
                    self.assertEqual([],r.calls);r.factory.assert_not_called()

    def test_native_cache_denial_does_not_retry_public_origin_or_change_identity(self):
        endpoint=ENDPOINT.removesuffix('/agents/fixture/a2a/chat')+'/cache/df_fixture'
        with runtime(status=404,error_body={'code':'NotAuthorizedOrNotFound'}) as r:
            status,body=di_a2a.native_send('GET',endpoint,None)
            self.assertEqual(404,status);self.assertEqual(1,len(r.calls))
            self.assertTrue(r.calls[0][1].startswith('https://managed.oci.oc-test.com/dataLakes/fixture-lake/'))
            self.assertEqual('effective-primary-canary',r.calls[0][2]['headers']['dh-user-principal'])
            self.assertEqual('native-lakeproxy-resource-principal',body['transport']);r.remote.assert_not_called()

    def test_native_query_denial_does_not_retry_workspace_gateway_or_change_identity(self):
        with runtime(status=404,error_body={'code':'NotAuthorizedOrNotFound'}) as r:
            status,body=di_a2a.native_send('POST',ENDPOINT,PACKET)
            self.assertEqual(404,status);self.assertEqual(1,len(r.calls))
            self.assertEqual('https://managed.oci.oc-test.com/dataLakes/fixture-lake'+urlsplit(ENDPOINT).path,r.calls[0][1])
            self.assertEqual('effective-primary-canary',r.calls[0][2]['headers']['dh-user-principal'])
            self.assertIs(r.signer,r.calls[0][2]['auth'])
            self.assertEqual('native-lakeproxy-resource-principal',body['transport']);r.remote.assert_not_called()

    def test_native_query_rejects_wrong_workspace_or_malformed_route_before_signing(self):
        targets=(ENDPOINT.replace('/fixture-workspace/','/other-workspace/'),
                 ENDPOINT.replace('/agents/fixture/','/agents/'+'a'*129+'/'),
                 ENDPOINT+'/extra',ENDPOINT+'?workspace=other',ENDPOINT+'#fragment')
        for endpoint in targets:
            with self.subTest(endpoint=endpoint),runtime() as r:
                with self.assertRaises(ValueError):di_a2a.native_send('POST',endpoint,PACKET)
                self.assertEqual([],r.calls);r.factory.assert_not_called();r.session_factory.assert_not_called()

    def test_cache_read_rejects_runtime_lake_or_workspace_mismatch_before_signing(self):
        endpoint=ENDPOINT.removesuffix('/agents/fixture/a2a/chat')+'/cache/df_fixture'
        with runtime() as r:
            from aidputils.agents.auth.util import auth_utils
            auth_utils.resolve_workspace_key=lambda:'another-workspace'
            with self.assertRaisesRegex(ValueError,'bound native workspace route'):
                di_a2a.native_send('GET',endpoint,None)
            self.assertEqual([],r.calls);r.remote.assert_not_called();r.factory.assert_not_called()
        with runtime() as r,patch.dict('os.environ',{'DATALAKE_ID':'other'}):
            with self.assertRaisesRegex(ValueError,'does not match'):
                di_a2a.native_send('GET',endpoint,None)
            self.assertEqual([],r.calls)

    def test_rp_failure_is_closed_and_redacted_before_http(self):
        with runtime(signer_error=ValueError('effective-primary-canary https://private.example/token')) as r:
            with self.assertRaises(ValueError) as raised:di_a2a.native_send('POST',ENDPOINT,PACKET)
            self.assertEqual(r.calls,[])
            r.factory.assert_called_once_with();r.remote.assert_not_called()
            self.assertNotIn('effective-primary-canary',str(raised.exception))
            self.assertNotIn('private.example',str(raised.exception))

    def test_cache_signer_failure_has_no_remote_or_operator_fallback(self):
        endpoint=ENDPOINT.removesuffix('/agents/fixture/a2a/chat')+'/cache/df_fixture'
        with runtime(signer_error=RuntimeError('principal-canary')) as r:
            with self.assertRaisesRegex(ValueError,'Compute resource-principal identity is unavailable') as raised:
                di_a2a.native_send('GET',endpoint,None)
            self.assertEqual([],r.calls);r.remote.assert_not_called()
            self.assertNotIn('canary',str(raised.exception))

    def test_http_error_metadata_retains_only_structural_code(self):
        for code in ('NotAuthorizedOrNotFound','https://secret.example/principal-canary'):
            with self.subTest(code=code),runtime(status=404,error_body={'code':code,'message':'effective-primary-canary'}) as r:
                _,body=di_a2a.native_send('POST',ENDPOINT,PACKET)
                self.assertEqual(body.get('errorCode'),'NotAuthorizedOrNotFound' if code.startswith('NotAuthorized') else None)
                self.assertNotIn('canary',json.dumps(body))

    def test_absent_rp_signer_does_not_send_an_unsigned_request(self):
        with runtime() as r:
            r.factory.return_value=None
            with self.assertRaises(ValueError):di_a2a.native_send('POST',ENDPOINT,PACKET)
            self.assertEqual(r.calls,[]);r.remote.assert_not_called()

    def test_transport_failure_does_not_echo_identity_or_url(self):
        with runtime(error=RuntimeError('effective-primary-canary https://private.example/token')) as r:
            with self.assertRaisesRegex(ValueError,'DI Agent transport failed') as raised:
                di_a2a.native_send('POST',ENDPOINT,PACKET)
            self.assertNotIn('effective-primary-canary',str(raised.exception))
            self.assertNotIn('private.example',str(raised.exception))
            r.session.close.assert_called_once()

    def test_non_success_exposes_only_safe_route_and_size_metadata(self):
        with runtime(status=403) as r:
            code,body=di_a2a.native_send('POST',ENDPOINT,PACKET)
            self.assertEqual(code,403)
            self.assertEqual(body,{'transport':'native-lakeproxy-resource-principal','principalBytes':len('effective-primary-canary')})
            self.assertNotIn('effective-primary-canary',json.dumps(body))

    def test_existing_response_limit_still_rejects_large_bodies_and_closes_http(self):
        with runtime() as r,patch.object(di_a2a,'MAX_BYTES',1):
            with self.assertRaisesRegex(ValueError,'exceeds the data tool limit'):
                di_a2a.native_send('POST',ENDPOINT,PACKET)
            r.session.close.assert_called_once()


def dataframe(rows=None,count=1,state='completed'):
    return {'result':{'status':{'state':state},'artifacts':[
        {'name':'execution-result','parts':[{'kind':'data','data':{'phase':'output','result':{
            'rows':[{'fixtureProfit':17.25}] if rows is None else rows,'columns':['fixtureProfit'],
            'row_count':count,'source_dfl':'from fixture |> summarize(fixtureProfit = sum(value))'}}}]},
        {'name':'final-answer','parts':[{'kind':'text','text':'Fixture explanation, not numerical authority.'}]}]}}


class TypedDiQueryTests(unittest.TestCase):
    def test_endpoint_is_bound_to_trusted_https_agent_without_credentials_or_redirect_query(self):
        self.assertTrue(di_a2a.endpoint_valid(ENDPOINT,'fixture'))
        for endpoint in (ENDPOINT.replace('/fixture/a2a','/another/a2a'),
                ENDPOINT.replace('https:','http:'),ENDPOINT.replace('example.oci.oc-test.com','attacker.example'),
                ENDPOINT.replace('https://','https://user:secret@'),ENDPOINT+'?redirect=other',ENDPOINT+'#fragment'):
            with self.subTest(endpoint_case=endpoint):self.assertFalse(di_a2a.endpoint_valid(endpoint,'fixture'))

    def test_only_completed_typed_financial_results_are_accepted(self):
        value=dataframe();original=json.loads(json.dumps(value))
        result=di_a2a.extract_result(value,10)
        self.assertEqual(result['data'],[{'fixtureProfit':17.25}])
        self.assertEqual(result['columns'],['fixtureProfit'])
        self.assertEqual(result['executedQuery'],'from fixture |> summarize(fixtureProfit = sum(value))')
        self.assertEqual(value,original)
        no_frame={'result':{'status':{'state':'completed'},'artifacts':[
            {'name':'final-answer','parts':[{'kind':'text','text':'Profit is 999.00'}]}]}}
        for invalid in ({'error':{'code':-32603}},dataframe(state='failed'),no_frame):
            with self.assertRaises(ValueError):di_a2a.extract_result(invalid,10)

    def test_completeness_limits_and_model_budget_are_preserved(self):
        self.assertTrue(di_a2a.extract_result(dataframe(count=2),10)['truncated'])
        self.assertTrue(di_a2a.extract_result(dataframe([{'fixtureProfit':1},{'fixtureProfit':2}],2),1)['truncated'])
        for count in (0,True,None):
            with self.assertRaisesRegex(ValueError,'invalid dataframe'):
                di_a2a.extract_result(dataframe(count=count),10)
        with patch.object(di_a2a,'MAX_MODEL_RESULT_BYTES',100):
            with self.assertRaisesRegex(ValueError,'model context budget'):
                di_a2a.extract_result(dataframe(),10)

    def test_fresh_queries_have_unique_ids_complete_provenance_and_no_operator_credentials(self):
        packets=[]
        def send(method,endpoint,packet):
            self.assertEqual((method,endpoint),('POST',ENDPOINT));packets.append(packet)
            return 200,dataframe()
        first=di_a2a.query(send,ENDPOINT,'fixture',question='What is fixture profit?',row_limit=1000)
        second=di_a2a.query(send,ENDPOINT,'fixture',dfl='from fixture |> take(1)',row_limit=1)
        self.assertNotEqual(packets[0]['id'],packets[1]['id'])
        self.assertEqual(first['provenance']['requestId'],packets[0]['id'])
        self.assertEqual(first['provenance']['agentId'],'fixture')
        self.assertEqual(first['provenance']['question'],'What is fixture profit?')
        self.assertEqual(second['provenance']['requestedQuery'],'from fixture |> take(1)')
        self.assertTrue(first['provenance']['complete'])
        self.assertIn('queriedAt',first['provenance']);self.assertGreaterEqual(first['provenance']['elapsedMs'],0)
        self.assertIn('fresh read-only',packets[0]['params']['message']['parts'][0]['text'])
        self.assertEqual(packets[0]['params']['message']['metadata']['di-agent']['diAgentOptions']['maxResultRows'],500)
        self.assertNotIn('authorization',json.dumps(packets).lower())

    def test_invalid_query_inputs_fail_before_transport_and_http_errors_have_no_fallback(self):
        send=Mock(return_value=(503,{}))
        for arguments in ({},{'question':'one','dfl':'two'},{'question':'','row_limit':1},
                          {'question':'fixture','row_limit':True},{'question':'fixture','row_limit':10001}):
            with self.assertRaises(ValueError):di_a2a.query(send,ENDPOINT,'fixture',**arguments)
        send.assert_not_called()
        with self.assertRaisesRegex(ValueError,'HTTP 503'):
            di_a2a.query(send,ENDPOINT,'fixture',question='Fixture question')


@unittest.skipUnless(importlib.util.find_spec('pyarrow'), 'Full-result tests require pyarrow')
class CompleteDiResultTests(unittest.TestCase):
    def fixture(self,count=228,inline=20):
        import pyarrow as pa
        rows=[{'fixtureProfit':float(i)} for i in range(count)]
        table=pa.Table.from_pylist(rows)
        sink=pa.BufferOutputStream()
        with pa.ipc.new_file(sink,table.schema) as writer:
            writer.write_table(table)
        raw=sink.getvalue().to_pybytes()
        payload={'found':True,'key':'df_fixture','row_count':count,'columns':table.column_names,
                 'size_bytes':len(raw),'data_base64':base64.b64encode(raw).decode()}
        response=dataframe(rows[:inline],count)
        response['result']['artifacts'][0]['parts'][0]['data']['result']['cache_key']='df_fixture'
        return response,payload,rows

    def sender(self,response,payload,code=200):
        calls=[]
        def send(method,url,packet):
            calls.append((method,url,packet))
            return (200,response) if method=='POST' else (code,payload)
        return send,calls

    def test_recovers_all_228_rows_from_20_row_inline_artifact(self):
        response,payload,rows=self.fixture()
        original=json.loads(json.dumps(response))
        send,calls=self.sender(response,payload)
        result=di_a2a.query(send,ENDPOINT,'fixture',question='Daily fixture profit')
        self.assertEqual(rows,result['data']);self.assertFalse(result['truncated'])
        self.assertTrue(result['provenance']['complete'])
        self.assertEqual((20,228),(result['provenance']['inlineRows'],result['provenance']['returnedRows']))
        self.assertEqual('full-arrow-cache',result['provenance']['retrieval'])
        self.assertEqual(('GET',ENDPOINT.removesuffix('/agents/fixture/a2a/chat')+'/cache/df_fixture',None),calls[1])
        self.assertEqual(response,original)

    def test_recovers_complete_column_metadata(self):
        response,payload,rows=self.fixture(count=1,inline=1)
        response['result']['artifacts'][0]['parts'][0]['data']['result']['columns']=[]
        send,_=self.sender(response,payload)
        result=di_a2a.query(send,ENDPOINT,'fixture',question='Fixture')
        self.assertEqual(['fixtureProfit'],result['columns']);self.assertEqual(rows,result['data'])

    def test_bound_data_plane_origin_is_used_when_card_host_only_routes_a2a(self):
        response,payload,_=self.fixture();send,calls=self.sender(response,payload)
        origin='https://data.example.oraclecloud.com'
        result=di_a2a.query(send,ENDPOINT,'fixture',question='Fixture',data_plane_endpoint=origin)
        self.assertTrue(result['provenance']['complete'])
        self.assertEqual(origin+'/20240831/dataLakes/fixture-lake/workspaces/fixture-workspace/deepinsights/cache/df_fixture',calls[1][1])
        for target in ('http://data.example.oraclecloud.com','https://attacker.example',
                       origin+'/other',origin+'?redirect=x',origin.replace('https://','https://user:secret@'),42):
            unused=Mock()
            with self.assertRaisesRegex(ValueError,'data-plane endpoint'):
                di_a2a.query(unused,ENDPOINT,'fixture',question='Fixture',data_plane_endpoint=target)
            unused.assert_not_called()

    def test_intentional_caller_row_limit_does_not_fetch_a_larger_result(self):
        response,payload,_=self.fixture()
        send,calls=self.sender(response,payload)
        result=di_a2a.query(send,ENDPOINT,'fixture',question='Fixture',row_limit=10)
        self.assertEqual(10,len(result['data']));self.assertTrue(result['truncated'])
        self.assertFalse(result['provenance']['complete']);self.assertEqual(1,len(calls))

    def test_missing_or_untrusted_reference_fails_without_get(self):
        for key in (None,'https://attacker.example/data','../other','df_bad?redirect=x'):
            response,payload,_=self.fixture()
            response['result']['artifacts'][0]['parts'][0]['data']['result']['cache_key']=key
            send,calls=self.sender(response,payload)
            with self.assertRaisesRegex(ValueError,'full-result reference'):
                di_a2a.query(send,ENDPOINT,'fixture',question='Fixture')
            self.assertEqual(1,len(calls))

    def test_missing_arrow_dependency_reports_packaging_requirement(self):
        response,payload,_=self.fixture();send,calls=self.sender(response,payload)
        with patch.dict(sys.modules,{'pyarrow':None}):
            with self.assertRaisesRegex(ValueError,'include it in the agent dependencies'):
                di_a2a.query(send,ENDPOINT,'fixture',question='Fixture')
        self.assertEqual(1,len(calls))

    def test_evicted_or_mismatched_cache_never_falls_back_to_preview(self):
        response,payload,_=self.fixture()
        for invalid in ({**payload,'found':False},{**payload,'key':'df_other'},
                        {**payload,'row_count':20},{**payload,'row_count':True}):
            send,_=self.sender(response,invalid)
            with self.assertRaisesRegex(ValueError,'unavailable or differs'):
                di_a2a.query(send,ENDPOINT,'fixture',question='Fixture')
        send,_=self.sender(response,payload,404)
        with self.assertRaisesRegex(ValueError,'HTTP 404'):
            di_a2a.query(send,ENDPOINT,'fixture',question='Fixture')

    def test_invalid_arrow_size_rows_and_schema_fail_closed(self):
        response,payload,_=self.fixture()
        _,short,_=self.fixture(20)
        for invalid in ({**payload,'data_base64':'not base64'},
                        {**payload,'size_bytes':payload['size_bytes']+1},
                        {**short,'row_count':228},
                        {**payload,'columns':['different']}):
            send,_=self.sender(response,invalid)
            with self.assertRaisesRegex(ValueError,'invalid Arrow'):
                di_a2a.query(send,ENDPOINT,'fixture',question='Fixture')

    def test_larger_preparation_budget_does_not_raise_default_model_budget(self):
        response,payload,rows=self.fixture(3000)
        send,_=self.sender(response,payload)
        with self.assertRaisesRegex(ValueError,'result byte budget'):
            di_a2a.query(send,ENDPOINT,'fixture',question='Fixture',row_limit=5000)
        result=di_a2a.query(send,ENDPOINT,'fixture',question='Fixture',row_limit=5000,
                             result_budget_bytes=1024*1024)
        self.assertEqual(rows,result['data']);self.assertTrue(result['provenance']['complete'])
        for budget in (True,0,-1,di_a2a.MAX_BYTES+1):
            unused=Mock()
            with self.assertRaisesRegex(ValueError,'byte budget'):
                di_a2a.query(unused,ENDPOINT,'fixture',question='Fixture',result_budget_bytes=budget)
            unused.assert_not_called()

    def test_arrow_decimal_and_date_preserve_values(self):
        import pyarrow as pa
        from datetime import date
        from decimal import Decimal
        response,_,_=self.fixture(count=21)
        rows=[{'day':date(2025,1,1),'amount':Decimal('123456789.123456')}]*21
        table=pa.Table.from_pylist(rows);sink=pa.BufferOutputStream()
        with pa.ipc.new_stream(sink,table.schema) as writer:writer.write_table(table)
        raw=sink.getvalue().to_pybytes()
        payload={'found':True,'key':'df_fixture','row_count':21,'columns':table.column_names,
                 'size_bytes':len(raw),'data_base64':base64.b64encode(raw).decode()}
        send,_=self.sender(response,payload)
        result=di_a2a.query(send,ENDPOINT,'fixture',question='Fixture')
        self.assertEqual({'day':'2025-01-01','amount':'123456789.123456'},result['data'][0])


if __name__=='__main__':unittest.main()
