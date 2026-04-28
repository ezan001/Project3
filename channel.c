#include "channel.h"

// Creates a new channel with the provided size and returns it to the caller
// A 0 size indicates an unbuffered channel, whereas a positive size indicates a buffered channel
chan_t* channel_create(size_t size)
{
    /* IMPLEMENT THIS */
    // allocate the channel structure
    chan_t* chan = (chan_t*) malloc(sizeof(chan_t));
    if(!chan) {
        return NULL;
    }

    // create underlying buffer
    chan->buffer = buffer_create(size);
    if(!chan->buffer) {
        free(chan);
	return NULL;
    }
    // initialize mutex
    pthread_mutex_init(&chan->mutex, NULL);
    // condition var for senders that need wait for space
    pthread_cond_init(&chan->send_cond, NULL);
    // condition var for receivers that need to wait for data
    pthread_cond_init(&chan->recv_cond, NULL);
    // make channel open when initialized
    chan->closed = false;
    return chan;
}

// Writes data to the given channel
// This can be both a blocking call i.e., the function only returns on a successful completion of send (blocking = true), and
// a non-blocking call i.e., the function simply returns if the channel is full (blocking = false)
// In case of the blocking call when the channel is full, the function waits till the channel has space to write the new data
// Returns SUCCESS for successfully writing data to the channel,
// WOULDBLOCK if the channel is full and the data was not added to the buffer (non-blocking calls only),
// CLOSED_ERROR if the channel is closed, and
// OTHER_ERROR on encountering any other generic error of any sort
enum chan_status channel_send(chan_t* channel, void* data, bool blocking)
{
    /* IMPLEMENT THIS */
    // check for valid channel pointer
    if(!channel) {
        return OTHER_ERROR;
    }

    // lock channel mutex to gain exclusive access to state and buffer
    pthread_mutex_lock(&channel->mutex);

    // check closed var after locking to avoid race condition
    if(channel->closed) {
        pthread_mutex_unlock(&channel->mutex);
        return CLOSED_ERROR;
    }

    // check blocking state
    if(blocking) {
        // blocking send
	// if channel closed while wait, immediate exit
	if(channel->closed) {
	    pthread_mutex_unlock(&channel->mutex);
	    return CLOSED_ERROR;
	}
        // try add message and return SUCCESS when buffer_add returns true
	if(buffer_add(data, channel->buffer)) {
	    pthread_cond_signal(&channel->recv_cond);
	    pthread_mutex_unlock(&channel->mutex);
	    return SUCCESS;
	}
	// situation when buffer is full, wait on sender condition var
	pthread_cond_wait(&channel->send_cond, &channel->mutex);
    }
    else {
        // blocking not send
	// lock mutex because they read/modify shared data
	if(buffer_add(data, channel->buffer)) {
	// wake one receiver if waiting
	    pthread_cond_signal(&channel->recv_cond);
	    pthread_mutex_unlock(&channel->mutex);
	    return SUCCESS;
	}
	else {
	    pthread_mutex_unlock(&channel->mutex);
	    return WOULDBLOCK;
	}
    }
}

// Reads data from the given channel and stores it in the function’s input parameter, data (Note that it is a double pointer).
// This can be both a blocking call i.e., the function only returns on a successful completion of receive (blocking = true), and
// a non-blocking call i.e., the function simply returns if the channel is empty (blocking = false)
// In case of the blocking call when the channel is empty, the function waits till the channel has some data to read
// Returns SUCCESS for successful retrieval of data,
// WOULDBLOCK if the channel is empty and nothing was stored in data (non-blocking calls only),
// CLOSED_ERROR if the channel is closed, and
// OTHER_ERROR on encountering any other generic error of any sort
enum chan_status channel_receive(chan_t* channel, void** data, bool blocking)
{
    /* IMPLEMENT THIS */
    // check valid channel and data pointer
    if(!channel || !data) {
        return OTHER_ERROR;
    }

    // lock channel
    pthread_mutex_lock(&channel->mutex);

    // if channel closed, immidiate fail
    if(channel->closed) {
        pthread_mutex_unlock(&channel->mutex);
        return CLOSED_ERROR;
    }
    // check blocking
    if(blocking) {
        // blocking
	// check close status
	if(channel->closed) {
	    pthread_mutex_unlock(&channel->mutex);
	    return CLOSED_ERROR;
	}
	// attempt to remove item from buffer
	void* item = buffer_remove(channel->buffer);
	if(item != BUFFER_EMPTY) {
	    // store retrieved pointer in caller's locatino, and set signal and lock status
	    *data = item;
	    pthread_cond_signal(&channel->send_cond);
	    pthread_mutex_unlock(&channel->mutex);
	    return SUCCESS;
	}
	// case when buffer is empty, wait for sender to add data
	pthread_cond_wait(&channel->recv_cond, &channel->mutex);
    }
    else {
        // non-blocking
	void* item = buffer_remove(channel->buffer);
	if(item == BUFFER_EMPTY) {
	     pthread_mutex_unlock(&channel->mutex);
	     return WOULDBLOCK;
	}
	*data = item;
	pthread_cond_signal(&channel->send_cond);
	pthread_mutex_unlock(&channel->mutex);
	return SUCCESS;
    }
}

// Closes the channel and informs all the blocking send/receive/select calls to return with CLOSED_ERROR
// Once the channel is closed, send/receive/select operations will cease to function and just return CLOSED_ERROR
// Returns SUCCESS if close is successful,
// CLOSED_ERROR if the channel is already closed, and
// OTHER_ERROR in any other error case
enum chan_status channel_close(chan_t* channel)
{
    /* IMPLEMENT THIS */
    // check channel valid
    if(!channel) {
        return OTHER_ERROR;
    }
    // lock channel
    pthread_mutex_lock(&channel->mutex);
    // return error if channel is already closed
    if(channel->closed) {
        pthread_mutex_unlock(&channel->mutex);
	return CLOSED_ERROR;
    }
    
    // mark channel closed true as close flag
    channel->closed = true;
    // broadcast to every thread
    pthread_cond_broadcast(&channel->send_cond);
    pthread_cond_broadcast(&channel->recv_cond);
    // Unlock and return success.
    pthread_mutex_unlock(&channel->mutex);
    return SUCCESS;
}

// Frees all the memory allocated to the channel
// The caller is responsible for calling channel_close and waiting for all threads to finish their tasks before calling channel_destroy
// Returns SUCCESS if destroy is successful,
// DESTROY_ERROR if channel_destroy is called on an open channel, and
// OTHER_ERROR in any other error case
enum chan_status channel_destroy(chan_t* channel)
{
    /* IMPLEMENT THIS */
    return SUCCESS;
}

// Takes an array of channels, channel_list, of type select_t and the array length, channel_count, as inputs
// This API iterates over the provided list and finds the set of possible channels which can be used to invoke the required operation (send or receive) specified in select_t
// If multiple options are available, it selects the first option and performs its corresponding action
// If no channel is available, the call is blocked and waits till it finds a channel which supports its required operation
// Once an operation has been successfully performed, select should set selected_index to the index of the channel that performed the operation and then return SUCCESS
// In the event that a channel is closed or encounters any error, the error should be propagated and returned through select
// Additionally, selected_index is set to the index of the channel that generated the error
enum chan_status channel_select(size_t channel_count, select_t* channel_list, size_t* selected_index)
{
    /* IMPLEMENT THIS */
    return SUCCESS;
}
