// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"



void consumer_thread(so_consumer_ctx_t *ctx)
{
	/* TODO: implement consumer thread */

	char out_buf[PKT_SZ];

	struct so_packet_t *pkt = malloc(PKT_SZ);
	//tot ce facem este sa scoatem din buffer
	//si procesam pachetul ca in serial.c
	//apoi il afisam ca acolo.
	while (ring_buffer_dequeue(ctx->producer_rb, pkt, PKT_SZ) != -1) {
		// luam exact modul de scriere din serial.c
		// si folosim fprintf in loc de write.
		int action = process_packet(pkt);
		unsigned long hash = packet_hash(pkt);
		unsigned long timestamp = pkt->hdr.timestamp;

		snprintf(out_buf, 256, "%s %016lx %lu\n",
											 RES_TO_STR(action), hash, timestamp);

		// fprintf(ctx->out_filename, "suntem la thread :)size :%d + t%lu\n", len,pkt->hdr.timestamp);
		fprintf(ctx->out_filename, "%s", out_buf);
		//write(ctx->out_filename, out_buf, len);
	}
}

//facut aceasta metoda doar sa nu mai crape checkStyle
//nu i convenea sa fie direct so_consumer_ctx_t
void *consumer_access(void *args)
{
		consumer_thread((so_consumer_ctx_t *)args);
		return NULL;
}

int create_consumers(pthread_t *tids,
										 int num_consumers,
										 struct so_ring_buffer_t *rb,
										 const char *out_filename)
{
	(void)tids;
	(void)num_consumers;
	(void)rb;
	(void)out_filename;

	FILE *out_file = fopen(out_filename, "w");

	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		so_consumer_ctx_t *ctx = malloc(sizeof(so_consumer_ctx_t));

		ctx->producer_rb = rb;
		ctx->out_filename = out_file;
		// fprintf(out_file,"%d",i);
		pthread_create(&tids[i], NULL, consumer_access, ctx);
	}

	return num_consumers;
}
