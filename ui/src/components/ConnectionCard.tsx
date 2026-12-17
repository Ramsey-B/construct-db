import { useState, type FormEvent } from 'react'
import { KeyRound } from 'lucide-react'
import { useAuth } from '../lib/auth'
import { Button } from './Button'

export function ConnectionCard() {
  const { connect } = useAuth()
  const [value, setValue] = useState('')

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (value.trim().length >= 24) connect(value.trim())
  }

  return (
    <form className="connection-card" onSubmit={submit}>
      <span className="eyebrow"><KeyRound size={14} />Local session</span>
      <h2>Connect your workspace</h2>
      <p>Enter the local bearer token. It stays in this browser tab and is never included in model context.</p>
      <label htmlFor="token">Bearer token</label>
      <input id="token" type="password" autoComplete="off" value={value} onChange={(event) => setValue(event.target.value)} placeholder="24+ characters" />
      <Button type="submit" disabled={value.trim().length < 24}>Connect</Button>
    </form>
  )
}
