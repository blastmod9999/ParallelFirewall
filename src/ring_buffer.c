// SPDX-License-Identifier: BSD-3-Clause

#include <stdlib.h>
#include <stdio.h>
#include "ring_buffer.h"
#include "packet.h"

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	ring->data = malloc(cap);
	if (!ring->data) {
		fprintf(stderr, "Malloc failded\n");
		return -1;
	}

	pthread_mutex_init(&ring->mutex_lock, NULL);
	//sem ne spune cate locuri libere sunt
	//cap reprezinta numarul de locuri/pachete deci
	//impartim la PKT_SZ sa stim.
	sem_init(&ring->sem_empty, 0, cap / PKT_SZ);
	//sem ne spune cate sunt full;
	sem_init(&ring->sem_full, 0, 0);
	//totul 0 la inceput pentru ca nu avem nimic in buffer
	//doar cap se modifica si stop nu este tripped
	ring->cap = cap;
	ring->stop = 0;
	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->len = 0;

	return 1;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */
	//
	// asteptam sa fie loc
	sem_wait(&ring->sem_empty);
	//blocam zona critica pt a nu avea altcineva acces
	pthread_mutex_lock(&ring->mutex_lock);

	//scriem dataele in buffer si verificam sa nu depasim
	//capacitatea ,  daca o depasim scriem incepand de la 0
	//nu este neaparat nevoie de acest tip de verificare
	//deoarece avem un numar de obiecte fix doar ca in
	//implementarea de pe wiki spune ca este recomandat
	//la fel se face si pentru dequeue sau in cazul in care
	//lucram pe bytes si nu pe obiecte cu o valoare fixa
	//adica in cazul in care nu imparteam la PKT_SZ era necesara
	//aceasta verificare.
	if (ring->write_pos + size < ring->cap) {
		memcpy(ring->data + ring->write_pos, data, size);
	} else {
		size_t remaining = ring->cap - ring->write_pos;

		memcpy(ring->data + ring->write_pos, data, remaining);
		size_t remaining_to_write = size - remaining;

		memcpy(ring->data, (char *)data + remaining, remaining_to_write);
	}

	ring->len += size;
	ring->write_pos = (ring->write_pos + size) % ring->cap;
	//deblocam accesul la zona critica
	pthread_mutex_unlock(&ring->mutex_lock);

	//semnalizam ca s a adaugat ceva in buffer
	sem_post(&ring->sem_full);
	return size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */
	//aceeasi logica ca la enqueue doar ca invers
	//este totul in oglinda
	sem_wait(&ring->sem_full);
	pthread_mutex_lock(&ring->mutex_lock);
	//este necesar pt oprire sa semnalizam ca nu mai avem
	//ce sa citim si sa iesim , fara aceasta conditie crapa
	if (ring->len == 0 && ring->stop) {
		pthread_mutex_unlock(&ring->mutex_lock);
		sem_post(&ring->sem_full);
		return -1;
	}
	//in oglinda cu enqueue
	if (size < ring->cap - ring->read_pos) {
		memcpy(data, ring->data + ring->read_pos, size);
	} else {
		size_t first_read = ring->cap - ring->read_pos;

		memcpy(data, ring->data + ring->read_pos, first_read);
		size_t remainint_to_read = size - first_read;

		memcpy((char *)data + first_read, ring->data, remainint_to_read);
	}

	ring->len -= size;
	ring->read_pos = (ring->read_pos + size) % ring->cap;
	//deblocam zona critica
	pthread_mutex_unlock(&ring->mutex_lock);
	sem_post(&ring->sem_empty);

	return size;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	//dealocam memoria
	free(ring->data);
	//distrugem mutex si semafoarele prin
	//metodele lor specifice
	pthread_mutex_destroy(&ring->mutex_lock);
	sem_destroy(&ring->sem_empty);
	sem_destroy(&ring->sem_full);
	//resetam tot inafara de stop care ramane
	//si va fi "tripped" la stop
	ring->cap = 0;
	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->len = 0;
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	//setam flagul de stop si ne asiguram
	//ca nu pune nimeni mana pe eli in acelasi
	//timp.
	pthread_mutex_lock(&ring->mutex_lock);
	ring->stop = 1;
	pthread_mutex_unlock(&ring->mutex_lock);
	//trimitem un semnal fals pt a trezi semafoarele sa nu
	//ramana nimeni blocat.
	sem_post(&ring->sem_full);
	//sem_post(&ring->sem_empty);
}
