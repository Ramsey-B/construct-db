import { createContext, useContext, useState, type ReactNode } from 'react'

type AuthValue = {
  token: string
  connect: (token: string) => void
  disconnect: () => void
}

const storageKey = 'constructdb-ui-token'
const AuthContext = createContext<AuthValue | null>(null)

function initialToken() {
  return sessionStorage.getItem(storageKey) ?? ''
}

export function AuthProvider({ children }: { children: ReactNode }) {
  const [token, setToken] = useState(initialToken)

  function connect(nextToken: string) {
    sessionStorage.setItem(storageKey, nextToken)
    setToken(nextToken)
  }

  function disconnect() {
    sessionStorage.removeItem(storageKey)
    setToken('')
  }

  return <AuthContext value={{ token, connect, disconnect }}>{children}</AuthContext>
}

export function useAuth() {
  const auth = useContext(AuthContext)
  if (!auth) throw new Error('useAuth must be used inside AuthProvider')
  return auth
}
