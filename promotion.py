"""Predeclared screening rules. Promotion permits full testing, never deployment."""
import statistics
RULES={'minimum_gain':1.05,'maximum_ttft_ratio':1.10,'minimum_gpu_free_mib':256,'minimum_host_free_mib':2048,'quality_repeats':2,'performance_repeats':3}
SCREEN_IDS=['Python/parse_csv_row','Python/allocate_cents','TypeScript/mergeIntervals','TypeScript/mapLimit','SQL/order_fanout_totals','Methods/missing-reference']
def metrics(quality,perf,memory):
 seconds=sum(r['seconds'] for r in quality)
 return {'passed':sum(bool(r['passed']) for r in quality),'cases':len(quality),'usable_per_hour':3600*sum(bool(r['passed']) for r in quality)/seconds if seconds else 0,'decode':statistics.median(r['timings']['predicted_per_second'] for r in perf) if perf else 0,'ttft':statistics.median(r['ttft'] for r in perf) if perf else 0,**memory}
def decide(baseline,candidate):
 b=baseline;c=candidate;reasons=[]
 if c.get('regressed_ids'):reasons.append('Previously passing cases regressed: '+', '.join(c['regressed_ids']))
 if not c.get('evidence_complete',False):reasons.append('Incomplete repeated screening evidence')
 if c.get('gpu_free_mib',-1)<RULES['minimum_gpu_free_mib']:reasons.append('Insufficient GPU headroom')
 if c.get('host_free_mib',-1)<RULES['minimum_host_free_mib']:reasons.append('Insufficient host memory headroom')
 if not b.get('ttft') or c.get('ttft',float('inf'))>b['ttft']*RULES['maximum_ttft_ratio']:reasons.append('Time to first token regressed beyond 10%')
 throughput=c.get('decode',0)/b['decode'] if b.get('decode') else 0
 usable=c.get('usable_per_hour',0)/b['usable_per_hour'] if b.get('usable_per_hour') else 0
 if max(throughput,usable)<RULES['minimum_gain']:reasons.append('Neither decode nor usable results/hour improved by 5%')
 return {'eligible_for_full':not reasons,'reasons':reasons,'decode_ratio':throughput,'usable_per_hour_ratio':usable}
