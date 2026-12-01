#!/bin/bash
# 같은 서버로 묶은 컨테이너용. 네트워크를 잡은 컨테이너(node-N)가 다시 뜨면 여기는 eth0가 없는
# 옛 네트워크에 남는다. 그것을 알아채고 끝내서 Docker가 새 네트워크로 다시 켜게 한다.
#   node-member.sh <명령...>
NET=${NODE_NET_DIR:-/sys/class/net/eth0}
"$@" &
child=$!
trap 'kill -TERM $child 2>/dev/null' TERM INT
miss=0
while kill -0 $child 2>/dev/null; do
  if [ -e "$NET" ]; then miss=0; else miss=$((miss + 1)); fi
  if [ $miss -ge 3 ]; then
    echo "node-member: $NET 없음, 새 네트워크로 다시 켜기 위해 끝냅니다" >&2
    kill -TERM $child; wait $child
    exit 70
  fi
  sleep 2 & wait $!
done
wait $child
