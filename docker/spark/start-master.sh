#!/bin/bash
# ZooKeeper가 과반일 때만 Spark master를 켠다. 과반이 아닐 때 켜지면 시작 오류를 무시한 채
# 투표에 참여하지 않는 master로 남아, 다른 master가 죽어도 이어받지 못한다 (2026-12-01 시험).
# 사용: start-master.sh <zk 주소들, 쉼표> <master 인자...>
zks=$1; shift
ready() {
  local z line
  for z in ${zks//,/ }; do
    line=$(timeout 3 bash -c "exec 3<>/dev/tcp/${z%:*}/${z#*:} && echo srvr >&3 && cat <&3" 2>/dev/null)
    [[ $line == *Mode:* ]] && return 0
  done
  return 1
}
until ready; do echo "ZooKeeper 과반을 기다림: $zks"; sleep 2; done
exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master "$@"
