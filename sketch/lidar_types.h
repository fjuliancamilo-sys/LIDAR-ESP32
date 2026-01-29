#pragma once
#include <stdint.h>

struct MetaFrameEx {
  uint8_t  node_id;
  uint32_t seq;
  uint32_t t_ms;
  float    rev_hz;
  uint16_t npts;
  uint8_t  duty;
} __attribute__((packed));

struct LidarPoint {
  uint16_t angle_q6; // deg = angle_q6/64
  uint16_t dist_q2;  // mm  = dist_q2/4
  uint8_t  quality;  // b0>>2
} __attribute__((packed));

// UDP scan header (magic 'L''S', ver=1)
struct ScanUdpHeader {
  uint8_t  m0;          // 'L'
  uint8_t  m1;          // 'S'
  uint8_t  ver;         // 1
  uint8_t  node_id;     // 1
  uint32_t seq;         // same as meta
  uint32_t t_ms;        // wrap time (millis)
  uint16_t npts;        // total points in scan
  uint8_t  frag_idx;    // 0..frag_cnt-1
  uint8_t  frag_cnt;    // total fragments
  uint16_t payload_len; // bytes of points in this packet
} __attribute__((packed));

struct ScanTxDesc {
  uint8_t  buf_idx;
  uint32_t seq;
  uint32_t t_ms;
  uint16_t npts;
};

struct RevEvent {
  uint8_t  buf_idx;  // 0/1
  uint32_t t_ms;
  uint16_t npts;
};
