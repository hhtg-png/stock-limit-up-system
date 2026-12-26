import axios from 'axios'
import type {
  LiveReviewAnchorsResponse,
  LiveReviewListResponse,
  LiveReviewSingleResponse
} from '@/types/live-review'

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 30000
})

export async function getLiveReviewAnchors(): Promise<LiveReviewAnchorsResponse> {
  const { data } = await api.get('/live-reviews/anchors')
  return data
}

export async function getLiveReviewList(params?: {
  anchor_name?: string
  keyword?: string
  limit?: number
  offset?: number
}): Promise<LiveReviewListResponse> {
  const { data } = await api.get('/live-reviews', { params })
  return data
}

export async function getLiveReviewByDate(
  liveDate: string,
  anchorName = '陆家嘴徐哥'
): Promise<LiveReviewSingleResponse> {
  const { data } = await api.get(`/live-reviews/${liveDate}`, {
    params: { anchor_name: anchorName }
  })
  return data
}

export async function getLatestLiveReview(
  anchorName?: string
): Promise<LiveReviewSingleResponse> {
  const { data } = await api.get('/live-reviews/latest', {
    params: anchorName ? { anchor_name: anchorName } : {}
  })
  return data
}

export interface LiveReviewNextDayResult {
  stock_code: string
  status: 'verified' | 'pending'
  same_day_change_pct?: number | null
  next_trade_date?: string | null
  next_change_pct?: number | null
  next_close?: number | null
  next_high?: number | null
  next_low?: number | null
  is_limit_up?: boolean
}

export async function checkLiveReviewNextDay(
  liveDate: string,
  anchorName = '陆家嘴徐哥'
): Promise<{
  live_date: string
  anchor_name: string
  checked_count?: number
  results: Record<string, LiveReviewNextDayResult>
}> {
  const { data } = await api.get(`/live-reviews/${liveDate}/next-day-check`, {
    params: { anchor_name: anchorName }
  })
  return data
}
