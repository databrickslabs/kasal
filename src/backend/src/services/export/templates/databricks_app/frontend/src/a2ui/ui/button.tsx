import * as React from "react"
import type { VariantProps } from "class-variance-authority"
import { cn } from "../lib/utils"
import { buttonVariants } from "./buttonVariants"

// Self-contained shadcn-style Button. Deliberately NO @radix-ui/react-slot:
// the A2UI renderer never uses `asChild`, and pulling Radix in augments the
// host app's global csstype (CSSProperties) with `--radix-*` keys, which breaks
// unrelated typed-style code in Kasal. A plain <button> keeps this embeddable.

export interface ButtonProps
  extends React.ButtonHTMLAttributes<HTMLButtonElement>,
    VariantProps<typeof buttonVariants> {}

const Button = React.forwardRef<HTMLButtonElement, ButtonProps>(
  ({ className, variant, size, type = "button", ...props }, ref) => (
    <button
      type={type}
      className={cn(buttonVariants({ variant, size, className }))}
      ref={ref}
      {...props}
    />
  ),
)
Button.displayName = "Button"

export { Button }
