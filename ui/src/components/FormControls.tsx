import { forwardRef, type InputHTMLAttributes, type SelectHTMLAttributes, type TextareaHTMLAttributes } from 'react'
import { cn } from '../lib/cn'

type ControlProps = { controlSize?: 'default' | 'compact' }

// Keep native form semantics, keyboard interaction, validation and refs. Styling
// lives with Button in controls.css; consumers own labels and layout only.
export const Input = forwardRef<HTMLInputElement, InputHTMLAttributes<HTMLInputElement> & ControlProps>(
  ({ className, controlSize = 'default', ...props }, ref) => <input ref={ref} className={cn('ui-control', className)} data-control-size={controlSize} {...props} />,
)
Input.displayName = 'Input'

export const Select = forwardRef<HTMLSelectElement, SelectHTMLAttributes<HTMLSelectElement> & ControlProps>(
  ({ className, controlSize = 'default', ...props }, ref) => <select ref={ref} className={cn('ui-control ui-select', className)} data-control-size={controlSize} {...props} />,
)
Select.displayName = 'Select'

export const Textarea = forwardRef<HTMLTextAreaElement, TextareaHTMLAttributes<HTMLTextAreaElement>>(
  ({ className, ...props }, ref) => <textarea ref={ref} className={cn('ui-control ui-textarea', className)} {...props} />,
)
Textarea.displayName = 'Textarea'
