# 10 ML 개선 조사 (2026-12-15)

개발 데이터 결과(07, 09 M117·M118, 원장 `R20261210-123139-ce2aea`·`R20261210-125911-dce6e1`)에서 남은 약점 네 가지를 논문으로 찾아보고, **아직 해 보지 않은 것만** 실험 후보로 정리한다. 실험은 RULES 6절(walk-forward, 묶음 20개 이하, 기준선보다 못하면 채택 안 함)을 따르고, 확정된 라벨·지표를 바꾸는 것은 사용자 승인 뒤에 한다.

## 약점과 지금 상태

| # | 약점 | 지금 값 | 이미 해 본 것 |
|---|---|---|---|
| W1 | 확률 크기가 덜 맞음 | 작은 코인 Brier 0.070~0.086, 상위 60 0.046~0.067 | 보정 없음(LightGBM 출력 그대로) |
| W2 | 날마다 편차가 큼 | PR-AUC 회차 편차 ±0.17, 날마다 양성 비율 0.10~0.36 | 회차별 값·평균±편차 보고(RULES 6절) |
| W3 | 피처를 더해도 안 오름 | v3(반쪽 변동성·급등락) 차이 0.001 이하 | 수익률·여러 구간 변동성(HAR형)·체결 매수 비율·호가 쏠림·시간대·BTC 연동 |
| W4 | 학습 기간 판단 근거 없음 | '10일이 낫다'는 라벨 기준이 바뀐 영향이라 철회(13 C-068) | 7·10·13일 고정 창 |

## 조사로 알게 된 것

- **W2의 상당 부분은 지표 성질이다.** PR-AUC는 양성 비율에 크게 흔들리고 ROC-AUC는 그렇지 않다는 결과가 시뮬레이션과 실제 사례로 나와 있다([Richardson 2024](https://consensus.app/papers/details/w:f7340121-eba8-4218-90a2-4899086577dc/)). PR-AUC는 양성이 많은 부분집단의 개선을 과하게 쳐 줄 수 있고 데이터셋끼리 절대 비교가 어렵다([McDermott 2024](https://consensus.app/papers/details/w:8713daaa-5c2d-4058-8c6e-7d1a41deaf9e/), [Sofaer 2019](https://consensus.app/papers/details/w:338657e4-9061-4283-877c-2dd08e0bb7e3/)). 우리 시험 날은 양성 비율이 0.10~0.36으로 3.6배 차이 나므로, 회차 편차를 모델 불안정으로만 읽으면 안 된다.
- **W1은 사후 보정으로 다룬다.** 보정 방법 전반([Silva Filho 2023](https://consensus.app/papers/details/w:66ce882d-4d2f-4193-aeb1-26d2fb0918a5/)) 중 isotonic 회귀는 불균형 데이터에서 전반적으로 낫지만 아주 불균형하면 불안정하다([Huang 2020](https://consensus.app/papers/details/w:ffdacaab-d74f-4523-b8ee-55c10684d8ea/)). isotonic은 ROC 볼록 껍질을 보존해 순위 성능을 해치지 않는다([Berta 2024](https://consensus.app/papers/details/w:3446800b-37a5-4451-af76-3970a72ed896/)).
- **W3에서 아직 안 쓴 것은 '호가 흐름(OFI)'이다.** 짧은 시간의 가격 변화는 최우선 호가의 수량·가격 변화로 만든 주문 흐름 불균형(OFI)이 주로 설명하고, 거래량보다 안정적이다([Cont 2013](https://consensus.app/papers/details/w:e3460559-2cbe-48ef-b7c3-2f9850d46124/)). 여러 줄을 합친 OFI가 더 낫고, 다른 자산의 지난 OFI는 미래 수익률 예측을 돕는다([Cont 2023](https://consensus.app/papers/details/w:26d2c49f-a774-44ea-b3c3-ce5d1d2711d0/)). 암호화폐는 체결의 공격 방향이 공개돼 OFI를 정확히 잴 수 있고([Vafin 2026](https://consensus.app/papers/details/w:18825f5c-e38b-4877-9b13-e1b5ca7ad348/)), 같은 호가·체결 피처의 중요도가 시가총액이 다른 코인끼리도 비슷했다([Bieganowski 2026](https://consensus.app/papers/details/w:6abff35e-c0c8-4d85-b210-52bb2e4fadc3/)). 우리는 호가를 1분 끝 값(쏠림)으로만 쓰고, 분 안의 호가 변화 흐름은 쓰지 않는다.
- **W3의 다른 후보: 주문 독성(VPIN).** 비트코인에서 거래량 묶음별 매수·매도 불균형(VPIN)이 다음 가격 급변(점프)을 예측했다([Kitvanitphasu 2025](https://consensus.app/papers/details/w:b4517d4c-ab65-4d9d-b792-427904724f8d/)). 점프는 시간에 몰려 오고 시간대 무늬가 있다([Saef 2024](https://consensus.app/papers/details/w:f55732e8-a3ba-4335-ad5c-6f6b6a9f73ae/)) — 시간대는 이미 있고 급등락은 v3에서 효과가 없었으므로 VPIN만 새 후보다. 1분 캔들의 매수·매도 거래량으로 근사할 수 있다(새 Gold 칸 필요 없음).
- **기준선을 하나 더 둬야 한다.** 암호화폐 변동성 예측에서 HAR 같은 단순 선형 모델이 LSTM·RF보다 못하지 않거나 더 낫다는 비교가 여럿이다([Dudek 2023](https://consensus.app/papers/details/w:9a927d70-ae38-4c89-9a73-06340513ec6e/), [Korkusuz 2025](https://consensus.app/papers/details/w:bdc1e4db-7bf4-40b2-8437-7e0879326c21/)). 05의 B2(HAR-RV)는 아직 비교하지 않았다. 같은 논문은 대형 코인의 지난 변동성이 중형 코인 예측을 돕는다고 했다 — 우리는 BTC만 쓴다.
- **W4는 창 방식과 가중으로 본다.** 학습 비율과 이동 창(rolling) 선택이 예측 정확도에 크게 작용했고([Akgun 2024](https://consensus.app/papers/details/w:5b7e4479-b072-4e2c-aecd-6e7995090d65/)), 시간이 지나 관계가 바뀌는 문제(개념 이동)에는 창 길이 조절과 최근 표본 가중이 기본 방법이다([Gama 2014](https://consensus.app/papers/details/w:a5e063ce-cf90-44fa-b45e-32023c35578c/)).

## 실험 후보 (순서대로, 한 묶음 12개 이하)

| 순서 | 무엇 | 약점 | 비용 | 판단 기준 | 승인 |
|---|---|---|---|---|---|
| E1 | 회차마다 양성 비율·ROC-AUC·PR-AUC÷양성 비율(lift)을 함께 내고, 안정성은 ROC·lift로 판단 | W2 | 코드만(실험 0개) | 편차가 지표 때문인지 모델 때문인지 가름 | 주 지표(PR-AUC)는 그대로 두고 보고만 더함. 주 지표 변경은 승인 필요(RULES 6절) |
| E2 | isotonic 보정(학습 구간 마지막 하루로 맞춤), 전체와 유동성 묶음별(상위 60·나머지) 두 가지 | W1 | 2개 | Brier·신뢰도 그림, ROC는 그대로여야 함 | 필요 없음 |
| E3 | HAR-RV 기준선(B2) | 기준선 | 1개 | 모델이 HAR보다 못하면 채택 안 함 | 필요 없음 |
| E4 | VPIN 근사(거래량 묶음 매수·매도 불균형) 피처 | W3 | 1~2개 | 같은 라벨에서 ROC·lift가 회차 대부분에서 오르는지 | 피처 추가 → feature_version v4 |
| E5 | 분 안의 호가 흐름 OFI(최우선·1~5줄)와 BTC의 지난 OFI | W3 | 3~4개 | E4와 같음 | Gold·ai_ready 칸을 새로 만들어야 해 데이터 사전(contracts)부터 고침 |
| E6 | 학습 창 7·10·14일 × 최근 표본 가중(반감기 2·4일) | W4 | 4개 | **같은 라벨 기준(창마다 다시 매기지 않음)**으로 ROC·lift 비교(C-068) | 라벨 정의는 그대로 |

정식 2주 데이터가 쌓이면 같은 후보를 그 데이터로 다시 확인한다(개발 데이터 결과는 탐색).
