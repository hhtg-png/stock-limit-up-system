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
