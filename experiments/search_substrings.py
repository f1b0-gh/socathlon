"""Dense scalar counts and the protected, selective URL occurrence fixture."""
from functools import partial
import json
import subprocess
from time import perf_counter_ns

from iceberg_guard_bench import query
from iceberg_guard_fixture import prepare_data, bind
from iceberg_guard_plan import compile_rules, index_field, planner
from search_campaign import Outcome, add_counters, load_index, measure, search_hits, verify


def broad(args,services,client,ice,out):
    import run_storage_comparison as campaign
    from cases import BASE
    from execution import execute
    from iceberg_tuning import LAYOUTS
    case_name = 'contains'
    small=campaign.prepare(services,ice,client,out,8,LAYOUTS['time256k'])
    case,routes,refusals=campaign.route_queries(args.converter,case_name,small)
    campaign.admit_routes(services,case,case_name,routes,small,4,refusals)
    source=campaign.prepare(services,ice,client,out,1_000_000,LAYOUTS['time256k'])
    case,routes,_=campaign.route_queries(args.converter,case_name,source)
    verify(sorted(client.rows("SELECT E,count() FROM events GROUP BY E")[0]),
           sorted([p['E'],125000] for p in BASE))
    request=dict(routes['hot']['count_query']['request'])
    request['pipelines']=['name: count_by_e\ntransformations:\n  - type: set_state\n    key: query_expression_template\n    val: SELECT sumIf(n, {query}) AS matches FROM (SELECT E, count() AS n FROM {table} GROUP BY E)\n']
    compiled=json.loads(subprocess.check_output([args.converter],input=json.dumps(request).encode()))
    (group,)=compiled['queries']
    verify(group['warnings'],[])
    (sql,)=group['sql']
    projected=dict(queries=[sql],settings=compiled['settings'],result_shape='detection_count')
    start=perf_counter_ns()
    client.raw("ALTER TABLE events ADD PROJECTION counts_by_e (SELECT E, count() GROUP BY E)")
    client.raw("ALTER TABLE events MATERIALIZE PROJECTION counts_by_e SETTINGS mutations_sync=2")
    build_ns=perf_counter_ns()-start
    bytes_on_disk=client.rows("SELECT sum(bytes_on_disk) FROM system.projection_parts WHERE active AND database=currentDatabase() AND table='events'")[0][0][0]
    if bytes_on_disk<=0:
        raise ValueError("Missing projection parts")

    def base(name):
        actual,sample=campaign.timed(services,case,routes[name],source)
        return Outcome(actual,sample.get('query_id'))

    def projected_count():
        services.query_settings={'optimize_use_projections':1}
        actual,_=execute(services,case,'rsigma_ch',projected)
        return Outcome(actual,services.last_query_id)

    names=['hot','pin','pysigma_ch','pysigma_esql','pysigma_lucene']
    operations={name:partial(base,name) for name in names}
    operations['projection']=projected_count
    samples=measure(operations,500000,args.session)
    add_counters(client,samples)
    for sample in samples:
        if sample['route'] in ('projection','hot'):
            optimized=sample['route']=='projection'
            verify(bool(sample['projections']),optimized)
            verify(sample['read_rows'],8 if optimized else 1_000_000)
    return dict(samples=samples,build_ns=build_ns,bytes_on_disk=bytes_on_disk,expected_count=500000,
                projection_sql=sql,source_snapshot=source['snapshot'],input_sha256=source['elastic_input_sha256'],
                routes={n:routes[n].get('count_query',routes[n]['compiled']) for n in names})


def url(args,services,client,ice,out):
    from conversion import python_conversion
    import pyarrow.parquet as pq
    data=out/'data'
    files,oracles=prepare_data(data,1_000_000)
    oracle=oracles['url-attack']
    verify(len(oracle),144)
    pin=bind(client,ice,data,files,1_000_000)
    rule=compile_rules(args.converter,pin)['url-attack']
    arguments,costs=index_field(args.guard,data,out,pin,'url')
    def batches():
        for path in sorted(data.glob('*.parquet')):
            for batch in pq.ParquetFile(path).iter_batches(batch_size=2000):
                yield batch.to_pylist()
    mapping={k:{'type':'long'} for k in ('occurrence','event_id','ts_ms')}
    mapping.update(site={'type':'keyword'},host={'type':'keyword'},url={'type':'keyword','normalizer':'lowercase'})
    verify(load_index(services,'url-bench',mapping,batches()),1_000_000)
    (compiled,)=python_conversion('pysigma_lucene',rule['rule'])
    body=dict(size=1000,track_total_hits=True,_source=False,sort=['occurrence','event_id'],
              query={'bool':{'filter':[compiled['query'],{'term':{'site':'paris'}},
                                      {'range':{'ts_ms':{'gte':1000,'lt':2000}}}]}})
    def lucene():
        return Outcome([r['sort'] for r in search_hits(services,'url-bench',body)])
    options=dict(rule['settings'],**pin['settings'])
    def lake(guard=None):
        rows,stats=client.rows(query(rule['predicate'],guard),options)
        return Outcome(rows,stats['query_id'])
    with planner(args.guard,arguments) as plan:
        expected_guard=plan('url','attack')
        if not expected_guard:
            raise ValueError('No selective file guard')
        def indexed():
            current=plan('url','attack')
            verify(current,expected_guard)
            return lake(current)
        samples=measure({'scan':lake,'index':indexed,'lucene':lucene},oracle,args.session)
    add_counters(client,samples)
    for s in samples:
        if s['route']!='lucene':
            verify(s['files'],3 if s['route']=='index' else 8)
    # Part 2 contains the Kelvin-sign match; part 7 is intentionally uncovered.
    verify([sum(n//125000==part for n,_ in oracle) for part in (0,2,7)],[48,48,48])
    return dict(samples=samples,expected=oracle,index_costs=costs,files=files,snapshot=pin['snapshot_id'],
                sql=query(rule['predicate'],expected_guard),elastic_body=body,elastic_mapping=mapping)
