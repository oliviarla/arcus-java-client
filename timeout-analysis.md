# 캐시 노드 ↔ WAS 간 타임아웃 원인 분석

## 1. 현상

- 전체 캐시 노드 ↔ **일부 테스트 장비 WAS** 간 타임아웃 발생
- 한번 발생 시 몇 회씩 연속으로 3초 이상 응답이 없어 타임아웃, 발생 간격은 수십 초일 때도 있음
- 처음엔 `WRITING` 상태로 보였으나, 실제로는 **`WRITING`, `READING` 등 다양한 상태**에서 발생
- TCP 재전송(retrans) 거의 없음, 패킷은 정상적으로 오가는 것으로 보임
- 평소 CPU/메모리는 넉넉하다고 판단했으나, **문제 시점에는 WAS CPU·메모리 사용률이 90% 이상**인 경우가 있었음

## 2. 분석 과정

### 2.1 Operation 상태의 의미 (arcus-java-client 코드 기준)

`TCPMemcachedNodeImpl.fillWriteBuffer()` 기준 상태 전이:

| 상태 | 의미 |
|---|---|
| `WRITE_QUEUED` | writeQ에서 전송 대기 중 |
| `WRITING` | readQ로 이동, op 버퍼를 노드 wbuf(기본 16KB)로 복사 중 (노드당 1개, writeQ 맨 앞) |
| `READING` | op 바이트가 **wbuf에 전부 복사됨** (소켓 실제 전송 여부와 무관), 응답 대기 중 |

-  **여러 상태에서 동시에 발생**함이 확인됨 → 특정 단계 문제가 아니라 **커넥션 파이프라인 전체가 멈춘 것**

```
readQ:  [READING][READING][WRITING]   ← 보냈거나 보내는 중, 응답 못 받음
writeQ: [WRITING][WRITE_QUEUED]...    ← 아직 못 보냄
```

파이프라인이 3초 이상 멈추면 큐 위치(상태)와 무관하게 줄줄이 타임아웃 → "한번 발생 시 몇 회씩" 현상과 일치.

### 2.2 재전송이 0인 이유

> Q. 캐시가 WAS로 응답을 보냈는데 WAS가 ACK를 보내지 않으면, 일정 시간 뒤 재전송이 발생해야 하지 않나?

재전송은 **송신 측이 보낸 데이터에 대한 ACK를 RTO(최소 200ms) 내에 받지 못했을 때** 발생한다. 따라서 WAS가 정말 ACK를 보내지 않았다면 캐시 쪽에서 재전송이 발생했어야 한다.
하지만 **ACK는 애플리케이션(JVM)이 아니라 커널 TCP 스택이 보낸다.**

```
캐시 응답 도착
  → WAS 커널 TCP 스택이 수신, 소켓 receive buffer(Recv-Q)에 적재
  → 커널이 즉시 ACK 송신 (delayed ACK라도 수십 ms 이내)
  ...
  → 나중에 앱(Arcus IO 스레드)이 read() 해서 Recv-Q에서 꺼냄
```

- **ACK 송신**과 **앱의 데이터 읽기**는 서로 독립적이다.
- GC·CPU 포화로 JVM IO 스레드가 멈춰도 커널은 계속 동작하므로 응답을 받으면 바로 ACK를 보낸다.
- 캐시는 ACK를 받았으므로 재전송하지 않는다. 응답 데이터는 WAS의 Recv-Q에 쌓인 채 앱이 읽어 가기를 기다린다.
- 앱이 계속 읽지 않아 Recv-Q가 가득 차면 커널은 `win=0` ACK를 보낸다. 이때 캐시는 새 데이터를 보내지 않고 zero-window probe만 보내며, 이는 재전송(`RetransSegs`)으로 집계되지 않는다.
- 요청 방향(WAS → 캐시)도 마찬가지다. IO 스레드가 멈춰 `write()`가 호출되지 않으면 커널은 보낼 데이터가 있는지조차 모르므로 재전송이 없다.

→ "재전송 0, 패킷은 정상적으로 오감, 그런데 앱은 3초 넘게 응답을 못 받음"이 동시에 성립할 수 있다.

**재전송이 실제로 발생하는 경우** (= 이번엔 해당하지 않았다는 근거):

| 경우 | 설명 |
|---|---|
| 패킷 유실 | 네트워크 경로에서 패킷이 사라짐 |
| 커널까지 정지 | VM 일시정지, hypervisor 스케줄링 지연 등으로 커널 자체가 ACK를 못 보냄 |
| 수신 측 커널이 패킷 drop | 메모리 부족으로 TCP 메모리 한도(`tcp_mem`)에 걸려 받은 패킷을 버림 |

→ **재전송 0 = 커널은 정상적으로 ACK를 보냈고, 앱(JVM)만 데이터를 읽지 못했다**는 해석과 일치. 네트워크 손실은 배제된다.

확인 방법:
- 타임아웃 시점 `ss -tmni dst <cache_ip>`의 Recv-Q > 0 → 앱이 응답을 못 읽었다는 직접 증거
- 메모리 사용률이 90%를 넘었으므로 커널 drop 카운터도 확인. 이 값들이 증가했다면 재전송 카운터도 함께 올라가 있어야 한다.
  ```
  nstat -az TcpExtTCPRcvQDrop TcpExtPruneCalled TcpExtRcvPruned TcpExtTCPMemoryPressures
  ```

### 2.3 원인 범위 좁히기

| 관찰 | 의미 |
|---|---|
| 캐시 노드 **전체**에서 발생 | 특정 캐시 서버 문제 아님 |
| **일부 WAS**에서만 발생 | 서버 원인이면 모든 WAS가 영향받아야 함 → WAS 쪽 문제 |
| 재전송 0 | 네트워크 손실 아님 |
| 여러 상태에서 동시 타임아웃 | 커넥션 단위 송수신 전체 정지 |
| 문제 시점 CPU·메모리 90%↑ | WAS 자원 포화 |

Arcus 클라이언트는 **IO 스레드 하나가 모든 캐시 노드의 송수신을 처리**하므로, 이 스레드/JVM이 멈추면 모든 노드·모든 상태의 op이 동시에 타임아웃된다.

## 3. 결론 (추정 원인)

**WAS 자원 포화로 인해 Arcus 클라이언트 IO 스레드가 제때 실행되지 못한 것.**

```
메모리 90%↑
  ├─ JVM 힙이면 → 잦은 GC / Full GC → STW pause + GC 스레드 CPU 점유
  └─ 호스트 메모리면 → page reclaim / compaction / swap 으로 프로세스 정지
        ↓
CPU 100% 근접 → Arcus IO 스레드 스케줄링 지연
        ↓
요청을 커널로 못 보내고, 응답도 못 읽음 (네트워크 정상, 재전송 0)
        ↓
WRITE_QUEUED / WRITING / READING 무관하게 3초 초과로 줄줄이 타임아웃
```

추가로 주의할 악순환:
- 타임아웃 → 애플리케이션 재시도 / DB fallback → 부하 증가
- 연속 타임아웃 임계치 초과 시 클라이언트가 노드 재연결 → 추가 지연

## 4. 확인 방법

1. **동시성 확인**: 같은 시각에 한 WAS에서 여러 캐시 노드 op이 동시에 타임아웃됐는지 → 그렇다면 클라이언트 측 정지 확정
2. **메모리 구분**: JVM 힙인지 호스트 메모리인지
   - `jstat -gcutil <pid> 1000`
   - `free -m`, `vmstat 1` (si/so, wa)
3. **CPU 점유 주체**: `top -H -p <pid>` → GC 스레드가 대부분이면 GC 문제
4. **GC 로그 대조**: `-Xlog:gc*,safepoint` 로그의 pause 시각 vs 타임아웃 시각
5. **컨테이너 환경**: `cpu.stat`의 `nr_throttled`, `throttled_usec` 증가 시점
6. **TCP 큐 상태** (타임아웃 시점): `ss -tmni dst <cache_ip>`
   - Recv-Q 적체 → 클라이언트가 못 읽음
   - Send-Q 적체 → 서버가 못 읽음
7. **zero window 여부**:
   - `nstat -az TcpExtTCPWinProbe TcpExtTCPToZeroWindowAdv TcpExtTCPFromZeroWindowAdv TcpExtTCPWantZeroWindowAdv`
   - 패킷 캡처: `tcp.analysis.zero_window || tcp.analysis.window_full`
   - 이 값들도 변화 없으면 데이터가 커널까지도 못 간 것 → 앱(IO 스레드) 정지
8. **IO 스레드 상태**: 장애 시점 `Memcached IO over ...` 스레드 덤프, async-profiler(wall 모드)
9. **부하 출처**: 테스트 장비에서 부하 테스트·다른 프로세스·주기 작업(배치, 로그 로테이션 등)이 겹쳤는지

## 5. 대응 방향

- **근본 해결은 WAS 쪽**: 힙 크기/GC 튜닝, 메모리 누수·과도한 객체 생성 점검, 부하 분산 또는 장비 사양 상향, IO 스레드에서 무거운 callback 제거
- 캐시 서버·네트워크 쪽 조치는 불필요해 보임
- 타임아웃 값 상향은 증상 완화일 뿐 근본 해결 아님
