import type { ComponentProps } from 'react'

/** Shared paragraph primitive; surrounding surfaces own density and emphasis. */
export function Text(props: ComponentProps<'p'>) {
  return <p {...props} />
}
