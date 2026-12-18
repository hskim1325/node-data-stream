// consumer.js : 주문 상태를 받아서 처리하는 협업 팀 (Subscribe)
// 실행: node consumer.js notify     → 고객 알림팀
//       node consumer.js dispatch   → 라이더 배차팀
//       node consumer.js settle     → 정산팀
//       node consumer.js aiops      → AIOps팀
// 토픽 하나를 여러 명이 함께 쓰면 뒤에 본인 이름을 붙인다: node consumer.js notify hong
// 끝낼 때는 Ctrl+C

require('dotenv').config({ quiet: true })
const { Kafka } = require('kafkajs')

const topic = process.env.TOPIC             // 접두사까지 포함한 토픽 이름 전체

// 1. 팀마다 기다리는 상태와 하는 일 (null을 돌려주면 그냥 지나간다)
const teams = {
  notify: { name: '고객 알림팀', work: (m) => `고객 앱에 "${m.status}" 알림을 보냅니다` },
  dispatch: { name: '라이더 배차팀', work: (m) => (m.status === '조리 시작' ? '가까운 라이더를 배정합니다' : null) },
  settle: { name: '정산팀', work: (m) => (m.status === '배달 완료' ? `가게 ${m.storeId}의 정산 금액을 계산합니다` : null) },
  aiops: { name: 'AIOps팀', work: (m) => `"${m.status}" 시각을 기록합니다 (${m.time})` },
}

const teamId = process.argv[2] || 'notify'
const team = teams[teamId]
if (!team) {
  console.error(`팀 이름은 ${Object.keys(teams).join(', ')} 중에서 고르세요`)
  process.exit(1)
}

// 2. 컨슈머 그룹: 팀마다 달라야 같은 메시지를 각자 받는다
const groupId = [teamId, 'group', process.argv[3]].filter(Boolean).join('-')

// 3. Data Stream 접속 정보 (producer.js와 같다)
const kafka = new Kafka({
  clientId: groupId,
  brokers: process.env.BROKERS.split(','),
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.ACCESS_KEY,
    password: process.env.SECRET_KEY,
  },
})

const consumer = kafka.consumer({ groupId })

async function main() {
  await consumer.connect()
  await consumer.subscribe({ topic, fromBeginning: true }) // 처음 구독하면 쌓여 있던 것부터 읽는다
  console.log(`[${team.name}] 기다리는 중... (그룹: ${groupId})`)

  // 4. 메시지가 올 때마다 실행된다
  await consumer.run({
    eachMessage: async ({ message }) => {
      const data = JSON.parse(message.value.toString())
      const result = team.work(data)
      if (result) console.log(`[${team.name}] 주문 ${data.orderId}: ${result}`)
    },
  })
}

main().catch((error) => {
  console.error('[오류]', error.message)
  process.exit(1)
})

// Ctrl+C를 누르면 그룹에서 깔끔하게 나간다
process.on('SIGINT', async () => {
  await consumer.disconnect()
  process.exit(0)
})
