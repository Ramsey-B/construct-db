import { cva, type VariantProps } from 'class-variance-authority'
import { forwardRef, type ButtonHTMLAttributes } from 'react'
import { cn } from '../lib/cn'

const buttonVariants = cva('ui-button inline-flex', {
  variants: {
    variant: { primary: '', secondary: '', ghost: '', danger: '' },
    size: { default: '', compact: '', icon: '', 'icon-compact': '' },
  },
  defaultVariants: { variant: 'primary', size: 'default' },
})

type ButtonProps = ButtonHTMLAttributes<HTMLButtonElement> & VariantProps<typeof buttonVariants>

export const Button = forwardRef<HTMLButtonElement, ButtonProps>(
  ({ className, variant = 'primary', size = 'default', ...props }, ref) => (
    <button ref={ref} data-variant={variant} data-size={size} className={cn(buttonVariants({ variant, size }), className)} {...props} />
  ),
)
Button.displayName = 'Button'

/** An icon action always has an accessible name and never submits a form by default. */
export const IconButton = forwardRef<HTMLButtonElement, Omit<ButtonProps, 'size'> & { 'aria-label': string; size?: 'icon' | 'icon-compact' }>(
  ({ variant = 'ghost', size = 'icon', type = 'button', title, ...props }, ref) => (
    <Button ref={ref} variant={variant} size={size} type={type} title={title ?? props['aria-label']} {...props} />
  ),
)
IconButton.displayName = 'IconButton'
