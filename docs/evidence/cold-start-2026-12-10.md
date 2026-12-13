# Cold start of 10 Dec 2026: recorded output (#71)

> Copied on 13 Dec 2026 from the read-only audit of the school cluster on 10 Dec 2026 (21:48 to
> 23:47 UTC), as the evidence for the "Cold start" section of
> [docs/failure-tests.md](../failure-tests.md). The output is as printed. Two edits: `k` stands
> for `kubectl -n bd-gr-05` with the team kubeconfig (the audit sourced it from a scratch
> script), and long listings are cut to the rows about the cold start, marked `[...]`. Nothing
> was changed on the cluster to get it.

The node's clock in `kubectl describe node` is UTC+2 (`+0200`); every other time is UTC.

## The node came back at 06:18:42 UTC

21:49:17 UTC, `kubectl get nodes -o wide` and `kubectl describe node leftover` (Conditions):

```
NAME       STATUS   ROLES    AGE   VERSION   INTERNAL-IP    EXTERNAL-IP   OS-IMAGE             KERNEL-VERSION      CONTAINER-RUNTIME
leftover   Ready    <none>   95d   v1.35.6   10.123.3.156   <none>        Ubuntu 24.04.5 LTS   6.8.0-155-generic   containerd://2.1.6

Conditions:
  Type                 Status  LastHeartbeatTime                 LastTransitionTime                Reason                       Message
  ----                 ------  -----------------                 ------------------                ------                       -------
  NetworkUnavailable   False   Thu, 10 Dec 2026 08:18:38 +0200   Thu, 10 Dec 2026 08:18:38 +0200   CalicoIsUp                   Calico is running on this node
  MemoryPressure       False   Thu, 10 Dec 2026 23:44:27 +0200   Sun, 06 Sep 2026 16:55:07 +0300   KubeletHasSufficientMemory   kubelet has sufficient memory available
  DiskPressure         False   Thu, 10 Dec 2026 23:44:27 +0200   Thu, 10 Dec 2026 01:06:16 +0200   KubeletHasNoDiskPressure     kubelet has no disk pressure
  PIDPressure          False   Thu, 10 Dec 2026 23:44:27 +0200   Sun, 06 Sep 2026 16:55:07 +0300   KubeletHasSufficientPID      kubelet has sufficient PID available
  Ready                True    Thu, 10 Dec 2026 23:44:27 +0200   Thu, 10 Dec 2026 08:18:42 +0200   KubeletReady                 kubelet is posting ready status
```

## Which pods restarted, and when they ran again

21:49:11 UTC, `k get events` (none kept) and, per container with a restart, its last
termination and the start of the running container:

```
No resources found in bd-gr-05 namespace.

ais-producer-64b64d77f6-f2h76 restarts 2 last: Error 1 2026-12-10T06:20:14Z | started 2026-12-10T06:20:16Z
api-7bdfd9f989-ng2mn restarts 1 last: None None None | started 2026-12-10T06:18:59Z
api-7bdfd9f989-qg6lk restarts 1 last: None None None | started 2026-12-10T06:18:48Z
cassandra-0 restarts 1 last: None None None | started 2026-12-10T06:19:41Z
dashboard-7b9774889b-xcfbg restarts 1 last: None None None | started 2026-12-10T06:20:00Z
hdfs-datanode-0 restarts 1 last: None None None | started 2026-12-10T06:19:49Z
hdfs-namenode-0 restarts 1 last: None None None | started 2026-12-10T06:19:22Z
kafka-0 restarts 1 last: None None None | started 2026-12-10T06:19:09Z
kafka-connect-574c8c5775-7xjjg restarts 1 last: None None None | started 2026-12-10T06:19:48Z
kafka-to-lake-ais-position-0 restarts 4 last: Error 1 2026-12-10T06:20:28Z | started 2026-12-10T06:20:49Z
kafka-to-lake-ais-position-8939d9a22c997810-exec-1 restarts 1 last: ContainerStatusUnknown 137 None | started None
kafka-to-lake-ais-static-0 restarts 4 last: Error 1 2026-12-10T06:20:33Z | started 2026-12-10T06:21:01Z
kafka-to-lake-ais-static-e988bba22c99795d-exec-1 restarts 1 last: ContainerStatusUnknown 137 None | started None
kafka-to-lake-weather-forecast-0 restarts 2 last: Error 1 2026-12-10T06:20:31Z | started 2026-12-10T06:20:32Z
kafka-to-lake-weather-forecast-9f5b65a22ca5af6c-exec-1 restarts 1 last: ContainerStatusUnknown 137 None | started None
kafka-to-lake-weather-observation-0 restarts 2 last: Error 1 2026-12-10T06:20:29Z | started 2026-12-10T06:20:30Z
kafka-to-lake-weather-observation-9947c8a22ca5adfa-exec-1 restarts 1 last: ContainerStatusUnknown 137 None | started None
ksqldb-5c9f79ddbc-m8cf7 restarts 1 last: None None None | started 2026-12-10T06:19:48Z
redis-7d4d8d4b74-5472f restarts 1 last: None None None | started 2026-12-10T06:19:30Z
schema-registry-79b556b667-8j2ws restarts 1 last: None None None | started 2026-12-10T06:19:48Z
```

The `-exec-1` rows with `ContainerStatusUnknown 137` are executor pods of 30 Nov whose drivers
were gone (#67), not part of this start.

23:45:58 UTC, the same drivers and producer two hours later (no restart since):

```
== recorder drivers and producer
NAME                                  UID                                    PHASE     IMAGE                                      RESTARTS   STARTED
kafka-to-lake-ais-position-0          ba875d92-9847-49aa-954e-79522b886ed8   Running   ghcr.io/vedat-esendag/spark-jobs:e02b0e0   4          2026-12-10T06:20:49Z
kafka-to-lake-ais-static-0            fffe846e-4f6f-4df6-b89a-677340d67477   Running   ghcr.io/vedat-esendag/spark-jobs:e02b0e0   4          2026-12-10T06:21:01Z
kafka-to-lake-weather-forecast-0      ea7c1c05-6dfb-41f8-8dff-320c166612fb   Running   ghcr.io/vedat-esendag/spark-jobs:e02b0e0   2          2026-12-10T06:20:32Z
kafka-to-lake-weather-observation-0   6255855e-4ff8-4554-8483-826c597bd285   Running   ghcr.io/vedat-esendag/spark-jobs:e02b0e0   2          2026-12-10T06:20:30Z
NAME                            PHASE     IMAGE                                                         RESTARTS   STARTED
ais-producer-64b64d77f6-f2h76   Running   ghcr.io/vedat-esendag/pf/ais-producer:issue14-fixes-8aef8a9   2          2026-12-10T06:20:16Z
```

## Why the recorders failed: HDFS in safe mode

21:50:45 UTC, `k logs kafka-to-lake-ais-position-0 --previous | grep -n -E 'ERROR|Exception' | head -12`
(only the last failed container's log is kept):

```
65:: org.apache.hadoop.hdfs.server.namenode.SafeModeException: Cannot create directory /checkpoints/kafka_to_lake/ais.position. Name node is in safe mode.
67:	at org.apache.hadoop.hdfs.server.namenode.FSNamesystem.newSafemodeException(FSNamesystem.java:1687)
89:	at org.apache.hadoop.ipc.RemoteException.instantiateException(RemoteException.java:121)
90:	at org.apache.hadoop.ipc.RemoteException.unwrapRemoteException(RemoteException.java:88)
179:Caused by: org.apache.hadoop.ipc.RemoteException(org.apache.hadoop.hdfs.server.namenode.SafeModeException): Cannot create directory /checkpoints/kafka_to_lake/ais.position. Name node is in safe mode.
181:	at org.apache.hadoop.hdfs.server.namenode.FSNamesystem.newSafemodeException(FSNamesystem.java:1687)
200:	at org.apache.hadoop.ipc.Client.warpIOException(Client.java:1614)
296:26/12/10 06:20:27 ERROR Utils: Uncaught exception in thread main
297:io.fabric8.kubernetes.client.KubernetesClientException: Failure executing: DELETE at: https://kubernetes.default.svc:443/api/v1/namespaces/bd-gr-05/services?labelSelector=spark-app-selector%3Dspark-acc69fe24ede4bfbb0611a31d43d612a. Message: services is for
298:	at io.fabric8.kubernetes.client.KubernetesClientException.copyAsCause(KubernetesClientException.java:205)
329:Caused by: io.fabric8.kubernetes.client.KubernetesClientException: Failure executing: DELETE at: https://kubernetes.default.svc:443/api/v1/namespaces/bd-gr-05/services?labelSelector=spark-app-selector%3Dspark-acc69fe24ede4bfbb0611a31d43d612a. Message: serv
365:26/12/10 06:20:27 ERROR Utils: Uncaught exception in thread main
```

The same log, the cleanup calls the failing driver could not make (`grep -o 'forbidden: ...' | sort | uniq -c`):

```
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "configmaps" in API group "" in the namespace "bd-gr-05"
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "configmaps" in API group "" in the namespace "bd-gr-05", metadata=ListMeta(_continue=null, remainingItemCount=null, resourceVersion=null, selfLink=null, additionalProperties={}), reason=Forbidden, status=Failure, additionalProperties={})
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "persistentvolumeclaims" in API group "" in the namespace "bd-gr-05"
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "persistentvolumeclaims" in API group "" in the namespace "bd-gr-05", metadata=ListMeta(_continue=null, remainingItemCount=null, resourceVersion=null, selfLink=null, additionalProperties={}), reason=Forbidden, status=Failure, additionalProperties={})
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "pods" in API group "" in the namespace "bd-gr-05"
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "pods" in API group "" in the namespace "bd-gr-05", metadata=ListMeta(_continue=null, remainingItemCount=null, resourceVersion=null, selfLink=null, additionalProperties={}), reason=Forbidden, status=Failure, additionalProperties={})
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "services" in API group "" in the namespace "bd-gr-05"
   2 forbidden: User "system:serviceaccount:bd-gr-05:spark" cannot deletecollection resource "services" in API group "" in the namespace "bd-gr-05", metadata=ListMeta(_continue=null, remainingItemCount=null, resourceVersion=null, selfLink=null, additionalProperties={}), reason=Forbidden, status=Failure, additionalProperties={})
```

## Why the producer failed: Schema Registry not answering yet

21:49:22 UTC, `k logs deploy/ais-producer --previous --tail=8` and `k logs deploy/ais-producer --tail=15`:

```
== producer previous
  File "/app/.venv/lib/python3.12/site-packages/httpx2/_transports/default.py", line 244, in handle_request
    with map_httpcore_exceptions():
         ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/lib/python3.12/contextlib.py", line 158, in __exit__
    self.gen.throw(value)
  File "/app/.venv/lib/python3.12/site-packages/httpx2/_transports/default.py", line 115, in map_httpcore_exceptions
    raise mapped_exc(message) from exc
httpx2.ConnectError: [Errno 111] Connection refused
```

```
== producer current
2026-12-10 06:20:18,591 INFO ais_producer: metrics on :9100/metrics and :9100/ready
2026-12-10 06:20:18,808 INFO ais_producer: subscribing to 1 bounding boxes
2026-12-10 06:20:47,631 INFO ais_producer: connected to wss://stream.aisstream.io/v0/stream
2026-12-10 06:20:50,184 INFO httpx2: HTTP Request: GET http://schema-registry:8081/associations/resources/-/ais.position?resourceType=topic&associationType=value "HTTP/1.1 200 OK"
2026-12-10 06:20:50,285 INFO httpx2: HTTP Request: GET http://schema-registry:8081/subjects/ais.position-value/versions/latest "HTTP/1.1 200 OK"
2026-12-10 06:20:56,202 INFO httpx2: HTTP Request: GET http://schema-registry:8081/associations/resources/-/ais.static?resourceType=topic&associationType=value "HTTP/1.1 200 OK"
2026-12-10 06:20:56,206 INFO httpx2: HTTP Request: GET http://schema-registry:8081/subjects/ais.static-value/versions/latest "HTTP/1.1 200 OK"
2026-12-10 13:16:25,062 INFO ais_producer: 5000 messages handled
2026-12-10 20:15:05,453 INFO ais_producer: 10000 messages handled
```

## What a failed driver start left behind (#67)

21:49:05 UTC, `k get pvc` and `k get cm`, the rows created by the cold start (`[...]` cuts the rest):

```
NAME                                                              STATUS   VOLUME                                     CAPACITY   ACCESS MODES   STORAGECLASS      VOLUMEATTRIBUTESCLASS   AGE
[...]
kafka-to-lake-ais-position-359363a25e9ca9aa-exec-1-pvc-0          Bound    pvc-937225ba-dc81-43d0-83e1-71509b9b8c06   20Gi       RWOP           hostpath-custom   <unset>                 15h
[...]
kafka-to-lake-ais-position-e7b23da25e9baacd-exec-1-pvc-0          Bound    pvc-8bf823a1-8a12-468d-a426-18f0dbf6437d   20Gi       RWOP           hostpath-custom   <unset>                 15h
[...]
kafka-to-lake-ais-static-75076ca25e9be432-exec-1-pvc-0            Bound    pvc-0bef0286-10c5-4631-a89f-498204011505   20Gi       RWOP           hostpath-custom   <unset>                 15h
kafka-to-lake-ais-static-bf9d2aa25e9cdab8-exec-1-pvc-0            Bound    pvc-d2f3c12d-08cc-40a6-ac22-aca25f644633   20Gi       RWOP           hostpath-custom   <unset>                 15h
[...]
kafka-to-lake-weather-forecast-51fadea25e9bb391-exec-1-pvc-0      Bound    pvc-de8abdd6-c70d-463c-9815-f9a6f2a61211   20Gi       RWOP           hostpath-custom   <unset>                 15h
[...]
kafka-to-lake-weather-forecast-bf2bfda25e9c68f0-exec-1-pvc-0      Bound    pvc-7a45852e-c5ea-4574-b205-e44428c1d74e   20Gi       RWOP           hostpath-custom   <unset>                 15h
[...]
kafka-to-lake-weather-observation-7d4208a25e9ba210-exec-1-pvc-0   Bound    pvc-059795fc-4880-4e89-9f5f-1786f8657037   20Gi       RWOP           hostpath-custom   <unset>                 15h
[...]
kafka-to-lake-weather-observation-a94f6ea25e9c6150-exec-1-pvc-0   Bound    pvc-d798b10f-2583-41b6-a918-5a75f25de7cc   20Gi       RWOP           hostpath-custom   <unset>                 15h
```

```
spark-exec-03a017a25e9bc3e4-conf-map 2026-12-10T06:19 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
spark-exec-3558b3a25e9bbb07-conf-map 2026-12-10T06:19 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
spark-exec-554375a25e9c6cab-conf-map 2026-12-10T06:20 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
spark-exec-6c34d5a25e9c73b4-conf-map 2026-12-10T06:20 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
spark-exec-74c355a25e9cb611-conf-map 2026-12-10T06:20 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
[...]
spark-exec-888cf0a25e9ce5ae-conf-map 2026-12-10T06:21 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
spark-exec-8e4d00a25e9bf247-conf-map 2026-12-10T06:20 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
[...]
spark-exec-a3ac85a25e9bb397-conf-map 2026-12-10T06:19 labels= {} keys= [('spark.kubernetes.namespace', 8), ('spark.properties', 164)] bin= []
```
