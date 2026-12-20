import { useEffect, useState, type ReactNode, type FormEvent } from 'react'
import { Button, Input } from 'antd'

export function SessionGate({ children }: { children: ReactNode }) {
  const [active, setActive] = useState(false)
  const [error, setError] = useState('')
  const check = async () => (await fetch('/api/v1/system/info', { cache: 'no-store' })).ok
  useEffect(() => { void check().then(setActive).catch(() => setError('无法连接平台')) }, [])
  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const form = event.currentTarget
    const credential = String(new FormData(form).get('credential') || '')
    form.reset()
    try {
      const r = await fetch('/api/v1/auth/session', { method: 'POST', headers: { 'X-Auth-Token': credential }, cache: 'no-store' })
      if (!r.ok || !await check()) { setError('登录失败，请核对平台令牌并使用 HTTPS 或本机地址'); return }
      setError(''); setActive(true)
    } catch { setError('无法连接平台') }
  }
  if (active) return <><Button onClick={async () => { try { const r = await fetch('/api/v1/auth/session', {method:'DELETE'}); if(r.ok) setActive(false); else setError('退出失败') } catch { setError('退出失败') } }}>退出登录</Button>{error && <span role="alert">{error}</span>}{children}</>
  return <main style={{maxWidth:360, margin:'10vh auto', padding:16}}><h1>平台登录</h1><form onSubmit={submit} autoComplete="off"><label>平台管理令牌<Input.Password name="credential" autoComplete="off" required /></label><Button type="primary" htmlType="submit">登录</Button>{error && <p role="alert">{error}</p>}</form></main>
}
