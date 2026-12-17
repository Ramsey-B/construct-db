import { Component, type ErrorInfo, type ReactNode } from 'react'
import { ErrorState } from './States'

type Props = { area: string; children: ReactNode }
type State = { failed: boolean }

export class ErrorBoundary extends Component<Props, State> {
  state: State = { failed: false }

  static getDerivedStateFromError(): State {
    return { failed: true }
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error(`ConstructDB ${this.props.area} boundary`, error, info.componentStack)
  }

  render() {
    if (this.state.failed) {
      return (
        <ErrorState
          title={`${this.props.area} stopped rendering`}
          reason="The rest of the workspace is still available. Reset this pane to continue."
          onRetry={() => this.setState({ failed: false })}
        />
      )
    }
    return this.props.children
  }
}
