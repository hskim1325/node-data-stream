// producer.js : 주문 상태를 Data Stream에 보내는 쪽 (Publish)
// 실행: node producer.js            → 주문 번호 A-1024로 보냄
//       node producer.js A-2048     → 원하는 주문 번호로 보냄

require('dotenv').config({ quiet: true })
const { Kafka, Partitioners } = require('kafkajs')

const topic = process.env.TOPIC             // 접두사까지 포함한 토픽 이름 전체
const orderId = process.argv[2] || 'A-1024'

// 1. Data Stream 접속 정보
const kafka = new Kafka({
  clientId: 'order-service',
  brokers: process.env.BROKERS.split(','),   // 접속 엔드포인트
  ssl: true,
  sasl: {
    mechanism: 'plain',
    username: process.env.ACCESS_KEY,        // 서브 계정 Access Key
    password: process.env.SECRET_KEY,        // 서브 계정 Secret Key
  },
})

const producer = kafka.producer({
  createPartitioner: Partitioners.DefaultPartitioner,
})

const statuses = ['접수', '조리 시작', '배달 출발', '배달 완료']
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

async function main() {
  await producer.connect()

  // 2. 상태가 바뀔 때마다 메시지를 하나씩 보낸다 (2초 간격)
  for (const status of statuses) {
    const message = { orderId, status, storeId: 'S-77', time: new Date().toISOString() }

    await producer.send({
      topic,
      messages: [{ key: orderId, value: JSON.stringify(message) }], // 키가 같으면 순서가 지켜진다
    })

    console.log(`[보냄] ${orderId} ${status}`)
    await sleep(2000)
  }

  await producer.disconnect()
}

main().catch((error) => {
  console.error('[오류]', error.message)
  process.exit(1)
})
