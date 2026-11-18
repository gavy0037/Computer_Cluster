#include "sha256.h"
#include <string.h>

static const uint32_t k[64] = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};
static uint32_t rotr(uint32_t x, unsigned n){
    return (x >> n) | (x << (32 - n));
}
static void compress(Sha256 *s, const uint8_t b[64]){
    uint32_t w[64];
    // turn the block bytes into 32 bit words
    for(int i = 0; i < 16; i++){
        w[i] = ((uint32_t)b[4 * i] << 24) | ((uint32_t)b[4 * i + 1] << 16) | ((uint32_t)b[4 * i + 2] << 8) | b[4 * i + 3];
    }
    for(int i = 16; i < 64; i++){
        uint32_t x = w[i - 15], y = w[i - 2];
        w[i] = w[i - 16] + (rotr(x, 7) ^ rotr(x, 18) ^ (x >> 3)) + w[i - 7] + (rotr(y, 17) ^ rotr(y, 19) ^ (y >> 10));
    }
    uint32_t a = s->h[0], b0 = s->h[1], c = s->h[2], d = s->h[3];
    uint32_t e = s->h[4], f = s->h[5], g = s->h[6], h = s->h[7];
    for(int i = 0; i < 64; i++){
        uint32_t t1 =  h + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ ((~e) & g)) + k[i] + w[i];
        uint32_t t2 = (rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b0) ^ (a & c) ^ (b0 & c));
        h = g;
        g = f;
        f = e;
        e = d + t1;
        d = c;
        c = b0;
        b0 = a;
        a = t1 + t2;
    }
    s->h[0] += a;
    s->h[1] += b0;
    s->h[2] += c;
    s->h[3] += d;
    s->h[4] += e;
    s->h[5] += f;
    s->h[6] += g;
    s->h[7] += h;
}

void sha256_init(Sha256 *s){
    *s = (Sha256){.h = {0x6a09e667, 0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19}};
}
void sha256_update(Sha256 *s, const void *data, size_t n){
    const uint8_t *p = data;
    s->bytes += n; // keep the original input length for the final padding
    while(n){
        size_t take = 64 - s->used;
        if (take > n) {
            take = n;
        }
        memcpy(s->block + s->used, p, take);
        s->used += take;
        p += take;
        n -= take;
        if (s->used == 64) { // process the block once it is full
            compress(s, s->block);
            s->used = 0;
        }
    }
}
Digest sha256_finish(Sha256 *s){
    uint64_t bits = s->bytes * 8; // save the input length before adding padding
    uint8_t one = 0x80, zero = 0, tail[8];
    sha256_update(s, &one, 1);
    while(s->used != 56){
        sha256_update(s, &zero, 1);
    }
    for(int i = 0; i < 8; i++){
        tail[7 - i] = (uint8_t)(bits >> (8 * i));
    }
    sha256_update(s, tail, 8);
    Digest out;
    for(int i = 0; i < 8; i++){
        for (int j = 0; j < 4; j++) {
            out.bytes[4 * i + j] = (uint8_t)(s->h[i] >> (24 - 8 * j));
        }
    }
    return out;
}

void digest_hex(Digest d, char out[65]){
    static const char digits[] = "0123456789abcdef";
    for (int i = 0; i < 32; i++) {
        out[2 * i] = digits[d.bytes[i] >> 4];
        out[2 * i + 1] = digits[d.bytes[i] & 15];
    }
    out[64] = '\0'; // 32 bytes become 64 hex characters
}

Err digest_parse(char *text, Digest *out){
    if (strlen(text) != 64) {
        return INVALID_ARGUMENT;
    }
    Digest d = {{0}};
    for(int i = 0; i < 64; i++){
        static const char digits[] = "0123456789abcdef";
        const char *p = strchr(digits, text[i]);
        if (!p) {
            return INVALID_ARGUMENT;
        }
        int value = (int)(p - digits);
        d.bytes[i / 2] |= (uint8_t)(value << (i % 2 ? 0 : 4));
    }
    *out = d;
    return OK;
}
