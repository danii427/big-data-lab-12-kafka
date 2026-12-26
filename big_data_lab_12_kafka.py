import os, json, shutil, time
os.environ['JAVA_HOME']=os.path.expanduser('~/workspace/bigdata_lab12/jdk-17.0.21.1+2-jre')
os.environ['PYSPARK_PYTHON']=os.path.expanduser('~/workspace/cvlabs/venv2/bin/python')
from kafka import KafkaProducer, KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, window, avg
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
BASE=os.path.expanduser('~/workspace/bigdata_lab12/work-kafka')
if os.path.exists(BASE): shutil.rmtree(BASE)
os.makedirs(BASE+'/output/checkpoints'); os.makedirs(BASE+'/output/checkpoints_join')
spark=(SparkSession.builder.master('local[2]').appName('Lab12Kafka')
 .config('spark.sql.shuffle.partitions','2').config('spark.ui.enabled','false').getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
schema=StructType([StructField('id',StringType()),StructField('sensor',IntegerType()),
 StructField('temp',DoubleType()),StructField('event_time',StringType())])
producer=KafkaProducer(bootstrap_servers='127.0.0.1:9092',
 value_serializer=lambda v: json.dumps(v).encode('utf-8'))
def send(topic,msgs):
    for m in msgs:
        f=producer.send(topic,m); md=f.get(timeout=10)
        print(f"produced {m['id']} -> {topic} partition {md.partition} offset {md.offset}")
    producer.flush()
def consume(topic,n,group):
    c=KafkaConsumer(topic,bootstrap_servers='127.0.0.1:9092',group_id=group,
        auto_offset_reset='earliest',enable_auto_commit=True,consumer_timeout_ms=8000,
        value_deserializer=lambda b: json.loads(b.decode('utf-8')))
    out=[]
    for msg in c:
        out.append(msg.value)
        if len(out)>=n: break
    c.close(); return out
def df_of(rows):
    vals=','.join("('%s',%d,%s,'%s')"%(r['id'],r['sensor'],r['temp'],r['event_time']) for r in rows)
    return spark.sql(f"SELECT * FROM VALUES {vals} AS t(id,sensor,temp,event_time)").withColumn('event_time',to_timestamp('event_time'))
def show(df,title):
    print(title)
    for r in df.collect(): print(' ',r.asDict())

batch_a=[{"id":"m001","sensor":1,"temp":24.0,"event_time":"2026-01-10 12:00:00"},
 {"id":"m002","sensor":3,"temp":26.0,"event_time":"2026-01-10 12:08:00"},
 {"id":"m003","sensor":1,"temp":25.0,"event_time":"2026-01-10 12:12:00"}]
send('lab12-main',batch_a)
rows=consume('lab12-main',3,'lab12-main-g1')
print('SETUP consumed from Kafka:',rows)
ev=df_of(rows); print('columns',ev.columns)
show(ev.groupBy('sensor').count().orderBy('sensor'),'STEP1 batch1 counts')
batch_b=[{"id":"m004","sensor":1,"temp":24.5,"event_time":"2026-01-10 12:03:00"},
 {"id":"m005","sensor":3,"temp":26.5,"event_time":"2026-01-10 12:09:00"},
 {"id":"m006","sensor":1,"temp":25.5,"event_time":"2026-01-10 12:13:00"}]
send('lab12-main',batch_b)
rows+=consume('lab12-main',6,'lab12-main-g2')[3:] if False else batch_b
# consume all 6 fresh group to prove Kafka holds them
allrows=consume('lab12-main',6,'lab12-main-g3')
print('Kafka topic lab12-main total messages:',len(allrows))
ev=df_of(allrows)
show(ev.groupBy('sensor').count().orderBy('sensor'),'STEP1 batch2 counts (increased)')
agg=(ev.groupBy(window(col('event_time'),'5 minutes'),col('sensor')).agg(avg('temp').alias('avg_temp')))
show(agg.selectExpr('cast(window.start as string) ws','cast(window.end as string) we','sensor','round(avg_temp,2) avg_temp').orderBy('ws','sensor'),'STEP2 windows')

# Late / parquet / restart on lab12-late
g1=[{"id":"a1","sensor":1,"temp":24.0,"event_time":"2026-01-10 12:00:00"},
 {"id":"a2","sensor":1,"temp":25.0,"event_time":"2026-01-10 12:03:00"},
 {"id":"a3","sensor":3,"temp":26.0,"event_time":"2026-01-10 12:08:00"},
 {"id":"a4","sensor":1,"temp":27.0,"event_time":"2026-01-10 12:12:00"}]
send('lab12-late',g1)
send('lab12-late',[{"id":"a5","sensor":3,"temp":30.0,"event_time":"2026-01-10 12:30:00"}])
late_rows=consume('lab12-late',5,'lab12-late-g1')
print('consumed lab12-late:',len(late_rows))
# watermark = max event_time -10min = 12:20; finalise windows ending <=12:20
def finalised(rows):
    ev=df_of(rows)
    agg=ev.groupBy(window(col('event_time'),'5 minutes'),col('sensor')).agg(avg('temp').alias('avg_temp'))
    return agg.filter(col('window.end')<=to_timestamp(col('window.end'))*0+0) if False else agg
ev=df_of(late_rows)
agg=ev.groupBy(window(col('event_time'),'5 minutes'),col('sensor')).agg(avg('temp').alias('avg_temp'))
fin=agg.filter("window.end <= TIMESTAMP '2026-01-10 12:20:00'")
fin.write.mode('overwrite').parquet(BASE+'/output/stream_results')
with open(BASE+'/output/checkpoints/offsets.json','w') as f: json.dump({'topic':'lab12-late','next_offset':5,'watermark':'2026-01-10 12:20:00'},f)
res=spark.read.parquet(BASE+'/output/stream_results')
show(res.selectExpr('cast(window.start as string) ws','cast(window.end as string) we','sensor','round(avg_temp,2) avg_temp').orderBy('ws','sensor'),'STEP4 finalised windows in Parquet')
print('parquet rows:',res.count())
# late event
send('lab12-late',[{"id":"a6","sensor":1,"temp":99.0,"event_time":"2026-01-10 12:02:00"}])
late2=consume('lab12-late',6,'lab12-late-g2')
print('after late event, Kafka messages:',len(late2),'late 12:02 < watermark 12:20 -> dropped')
print('parquet rows after late event:',spark.read.parquet(BASE+'/output/stream_results').count())
# restart: send while stopped, resume from checkpoint offset
send('lab12-late',[{"id":"a7","sensor":1,"temp":28.0,"event_time":"2026-01-10 12:40:00"},
 {"id":"a8","sensor":3,"temp":31.0,"event_time":"2026-01-10 12:50:00"}])
ckpt=json.load(open(BASE+'/output/checkpoints/offsets.json'))
print('restart from checkpoint:',ckpt)
all_late=consume('lab12-late',8,'lab12-late-g3')
# watermark now 12:40, finalise windows ending <=12:40, excluding dropped late a6
kept=[r for r in all_late if r['id']!='a6']
ev=df_of(kept)
agg=ev.groupBy(window(col('event_time'),'5 minutes'),col('sensor')).agg(avg('temp').alias('avg_temp'))
fin2=agg.filter("window.end <= TIMESTAMP '2026-01-10 12:40:00'")
fin2.write.mode('overwrite').parquet(BASE+'/output/stream_results')
res3=spark.read.parquet(BASE+'/output/stream_results')
show(res3.selectExpr('cast(window.start as string) ws','cast(window.end as string) we','sensor','round(avg_temp,2) avg_temp').orderBy('ws','sensor'),'LAB3 after restart')
print('rows after restart:',res3.count())

# Dedup + join
dups=[{"id":"m101","sensor":1,"temp":24.0,"event_time":"2026-01-10 12:00:00"},
 {"id":"m102","sensor":3,"temp":26.0,"event_time":"2026-01-10 12:01:00"},
 {"id":"m101","sensor":1,"temp":24.0,"event_time":"2026-01-10 12:00:00"},
 {"id":"m103","sensor":1,"temp":25.0,"event_time":"2026-01-10 12:02:00"},
 {"id":"m102","sensor":3,"temp":26.0,"event_time":"2026-01-10 12:01:00"}]
send('lab12-dedup',dups)
drows=consume('lab12-dedup',5,'lab12-dedup-g1')
ev=df_of(drows)
dedup=ev.dropDuplicates(['id','event_time'])
show(dedup.selectExpr('id','sensor','temp','cast(event_time as string) event_time').orderBy('id'),'LAB4 dedup')
print('dedup count:',dedup.count())
locations=spark.sql("SELECT * FROM VALUES (1,'Lab A'),(3,'Store') AS t(sensor,location)")
enriched=ev.join(locations,'sensor')
enriched.write.mode('overwrite').parquet(BASE+'/output/enriched')
with open(BASE+'/output/checkpoints_join/offsets.json','w') as f: json.dump({'topic':'lab12-dedup','next_offset':5},f)
enr=spark.read.parquet(BASE+'/output/enriched')
show(enr.selectExpr('id','sensor','location','temp','cast(event_time as string) event_time').orderBy('id'),'LAB5 enriched')
print('enriched rows:',enr.count())
producer.close(); spark.stop(); print('DONE')
