/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { formatLogQuota } from '@/lib/format'

type Translate = (key: string, opts?: Record<string, unknown>) => string

const QUOTA_OPERATIONS: Record<string, { label: string; named: string }> = {
  'token.quota_adjust': {
    label: 'Adjust API token quota',
    named: 'Adjust quota for API token “{{name}}”',
  },
  'user.quota_add': {
    label: 'Increase user quota',
    named: 'Increase quota for user “{{name}}”',
  },
  'user.quota_subtract': {
    label: 'Decrease user quota',
    named: 'Decrease quota for user “{{name}}”',
  },
  'user.quota_override': {
    label: 'Override user quota',
    named: 'Override quota for user “{{name}}”',
  },
}

function quotaText(value: unknown, t: Translate): string {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return formatLogQuota(value)
  }
  if (typeof value === 'string' && value.trim()) return value
  return t('Not recorded')
}

export function buildQuotaAuditOperation(
  action: string,
  params: Record<string, unknown>,
  success: boolean,
  t: Translate
) {
  const unknownMode = action === 'generic' && params.action === 'add_quota'
  const operation = unknownMode
    ? { label: 'Adjust user quota', named: 'Adjust quota for user “{{name}}”' }
    : QUOTA_OPERATIONS[action]
  if (!operation) return null
  const isTokenAdjustment = action === 'token.quota_adjust'
  const rawName = isTokenAdjustment ? params.name : params.target_username
  const name = typeof rawName === 'string' ? rawName.trim() : ''
  const rawId = isTokenAdjustment ? params.id : params.target_user_id
  let id = ''
  if (typeof rawId === 'number' && Number.isFinite(rawId)) {
    id = String(rawId)
  } else if (typeof rawId === 'string') {
    id = rawId.trim()
  }
  let headline = name ? t(operation.named, { name }) : t(operation.label)
  if (!name && !id) headline = `${headline} · ${t('Target not recorded')}`
  const identifier = id ? t('(ID: {{id}})', { id }) : ''
  const summary = id
    ? t('{{operation}} (ID: {{id}})', { operation: headline, id })
    : headline
  let requested = params.requested_quota ?? params.quota
  if (action === 'token.quota_adjust') requested = params.amount
  if (requested === undefined && success && action === 'user.quota_override') {
    requested = params.to
  }
  const amount = quotaText(requested, t)
  let description = t('Requested quota: {{quota}}', { quota: amount })
  let mode = t(operation.label)
  if (unknownMode) {
    mode = String(params.mode || t('Not recorded'))
  } else if (isTokenAdjustment) {
    if (params.operation === 'increase') mode = t('Increase quota')
    else if (params.operation === 'decrease') mode = t('Decrease quota')
    else mode = t('Not recorded')
    description = `${mode} · ${description}`
  }
  const fields: { label: string; value: string; copyable?: boolean }[] = [
    {
      label: t(isTokenAdjustment ? 'Token Name' : 'Target username'),
      value: name || t('Not recorded'),
    },
    {
      label: t(isTokenAdjustment ? 'Token ID' : 'User ID'),
      value: id || t('Not recorded'),
      copyable: !!id,
    },
    {
      label: t('Adjustment mode'),
      value: mode,
    },
    { label: t('Requested quota'), value: amount },
  ]
  if (success) {
    const before = quotaText(params.from, t)
    const after = quotaText(params.to, t)
    const unchanged =
      params.from !== undefined &&
      params.from !== null &&
      params.from !== '' &&
      params.from === params.to &&
      (typeof params.from === 'string' || typeof params.from === 'number')
    let change = `${before} → ${after}`
    if (unchanged) change = `${t('Quota unchanged')} · ${change}`
    description = `${description} · ${change}`
    fields.push(
      { label: t('Quota before adjustment'), value: before },
      { label: t('Quota after adjustment'), value: after }
    )
    if (isTokenAdjustment && params.replayed === true) {
      const replay = t('Adjustment already applied')
      description = `${description} · ${replay}`
      fields.push({ label: t('Note'), value: replay })
    }
  } else {
    const reasons: Record<string, string> = {
      invalid_parameters: t('Invalid adjustment parameters'),
      permission_denied: t('Insufficient permission to adjust this user'),
      target_not_found: t('Target user not found'),
      quota_limit_exceeded: isTokenAdjustment
        ? t('Token quota limit exceeded')
        : t('Wallet quota limit exceeded'),
      unlimited_quota: t(
        'The API key has unlimited quota and cannot be adjusted'
      ),
      insufficient_quota: t('Insufficient balance'),
      token_not_found: t('API key does not exist'),
      invalid_idempotency_key: t('A valid Idempotency-Key header is required'),
      idempotency_conflict: t(
        'This idempotency key was already used for a different adjustment'
      ),
      commit_unknown: t(
        'Quota adjustment could not be confirmed. Retry with the same Idempotency-Key'
      ),
      quota_unavailable: t('Token quota is temporarily unavailable'),
      database_error: t('Quota update failed'),
    }
    const reason =
      typeof params.failure_reason === 'string'
        ? reasons[params.failure_reason]
        : undefined
    if (reason) description = `${description} · ${reason}`
    fields.push({
      label: t('Failure reason'),
      value: reason || t('Not recorded'),
    })
  }
  return { headline, summary, identifier, description, fields }
}
