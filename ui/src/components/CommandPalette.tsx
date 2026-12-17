import * as Dialog from '@radix-ui/react-dialog'
import { Command } from 'cmdk'
import { BarChart3, Brain, Database, Search, Settings, Sparkles } from 'lucide-react'
import { useNavigate } from '@tanstack/react-router'

const destinations = [
  { label: 'Open catalog', route: '/catalog', icon: Database },
  { label: 'New dashboard', route: '/dashboards', icon: BarChart3 },
  { label: 'Open memory', route: '/memory', icon: Brain },
  { label: 'Open model settings', route: '/settings/models', icon: Settings },
] as const

export function CommandPalette({ open, onOpenChange }: { open: boolean; onOpenChange: (open: boolean) => void }) {
  const navigate = useNavigate()

  function choose(route: (typeof destinations)[number]['route']) {
    void navigate({ to: route })
    onOpenChange(false)
  }

  return (
    <Dialog.Root open={open} onOpenChange={onOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="dialog-overlay" />
        <Dialog.Content className="command-dialog" aria-describedby={undefined}>
          <Dialog.Title className="sr-only">Command palette</Dialog.Title>
          <Command label="Global commands">
            <div className="command-search"><Search size={17} /><Command.Input autoFocus placeholder="Go to a collection, dashboard, or setting…" /></div>
            <Command.List>
              <Command.Empty>No matching commands.</Command.Empty>
              <Command.Group heading="Workspace">
                {destinations.map(({ label, route, icon: Icon }) => (
                  <Command.Item key={route} value={label} onSelect={() => choose(route)}><Icon size={17} /><span>{label}</span></Command.Item>
                ))}
              </Command.Group>
              <Command.Group heading="Agent">
                <Command.Item value="Ask ConstructDB" onSelect={() => { window.dispatchEvent(new Event('open-agent')); onOpenChange(false) }}><Sparkles size={17} /><span>Focus the agent composer</span><kbd>⌘ L</kbd></Command.Item>
              </Command.Group>
            </Command.List>
          </Command>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}
