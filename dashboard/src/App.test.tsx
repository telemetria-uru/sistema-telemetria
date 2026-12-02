import { render, screen } from '@testing-library/react'
import { expect, test } from 'vitest'
import { App } from './App'

test('renders the system name', () => {
  render(<App />)
  expect(screen.getByRole('heading', { level: 1 }).textContent).toBe('Sistema de telemetría')
})
