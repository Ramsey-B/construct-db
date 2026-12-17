import { FileText } from 'lucide-react'
import { useEffect, useState } from 'react'
import type { ChatAttachment as Attachment } from '../lib/api'

export function ChatAttachment({ file, token, threadID, action }: { file: Attachment; token: string; threadID: string; action?: React.ReactNode }) {
  const [preview, setPreview] = useState('')
  const [error, setError] = useState('')
  const path = `/ui/threads/${encodeURIComponent(threadID)}/attachments/${encodeURIComponent(file.id)}`
  useEffect(() => {
    if (!file.mime.startsWith('image/')) return
    const abort = new AbortController()
    let url = ''
    void fetch(path, { headers: { Authorization: `Bearer ${token}` }, signal: abort.signal }).then(async response => { if (!response.ok) throw Error('Image preview unavailable'); const blob = await response.blob(); if (!abort.signal.aborted) { url = URL.createObjectURL(blob); setPreview(url) } }).catch(() => { if (!abort.signal.aborted) setError('Preview unavailable') })
    return () => { abort.abort(); if (url) URL.revokeObjectURL(url) }
  }, [file.mime, path, token])
  async function download() {
    try { const response = await fetch(path, { headers: { Authorization: `Bearer ${token}` } }); if (!response.ok) throw Error('File could not be downloaded'); const url = URL.createObjectURL(await response.blob()); const link = document.createElement('a'); link.href = url; link.download = file.filename; link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000) } catch { setError('Download unavailable') }
  }
  return <div className="attachment-card">{preview ? <img src={preview} alt={file.filename} /> : <FileText size={16} />}<span><button type="button" title={file.filename} onClick={() => void download()}>{file.filename}</button><small>{Math.max(1, Math.round(file.size / 1024))} KB {error}</small></span>{action}</div>
}
