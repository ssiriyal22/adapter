package com.aa.nxop.autoconfiguration.kafka.producer;

import com.aa.nxop.autoconfiguration.transaction.TransactionContext;
import com.aa.nxop.autoconfiguration.transaction.TransactionHelper;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.ProducerListener;

/**
 * A standard listener implementation for ProducerListener 
 * 
 * @author 976571
 * @version 1.1
 * @since 09/21/2025
 */

public final class SpringKafkaProducerListener extends TransactionHelper 
											   implements ProducerListener<String, String> {
	
    private static final Logger logger = LoggerFactory.getLogger(SpringKafkaProducerListener.class);
    
    private String targetId;
    private ProducerStatusListener statusListener;
    
    public SpringKafkaProducerListener(String targetId, ProducerStatusListener statusListener) {
    	this.targetId = targetId;
    	this.statusListener = statusListener;
	}

    @Override
    public void onSuccess(ProducerRecord<String, String> record, RecordMetadata meta) {
    	Map<String, String> headers = buildHeaders(record);
    	setTxId(headers);
    	
    	if(this.statusListener != null) {
    		if(logger.isTraceEnabled()) {
    			logger.trace("Sent record(key={}) meta(topic={}, partition={}, offset={})",
    						 record.key(), meta.topic(), meta.partition(), meta.offset());
    		}
    		this.statusListener.onSuccess(buildPublishStatus(record, meta, headers));
    	} else {
    		logger.debug("Sent record(key={}) meta(topic={}, partition={}, offset={})",
    					 record.key(), meta.topic(), meta.partition(), meta.offset());
    	}
    }

    @Override
    public void onError(ProducerRecord<String, String> record, RecordMetadata meta, Exception exception) {
    	Map<String, String> headers = buildHeaders(record);
    	setTxId(headers);

    	boolean errorHandled = false;
    	if(this.statusListener != null) {
    		errorHandled = this.statusListener.onError(buildPublishStatus(record, meta, headers), exception);
    	}
    	if(!errorHandled) {
    		throw new RuntimeException("Sending message to kafka failed: (key=" + record.key() + ")",
    	                               exception);
    	}        
    }
    
    private PublishStatus buildPublishStatus(ProducerRecord<String, String> record,
    										RecordMetadata meta, 
    										Map<String, String> headers) {
		return new PublishStatus(targetId,
								 meta.topic(),
								 meta.partition(), 
								 meta.offset(), 
								 record.key(), 
								 record.value(), 
								 Collections.unmodifiableMap(headers));
    }
    
    private Map<String, String> buildHeaders(ProducerRecord<String, String> record) {
		Map<String, String> headers = new HashMap<>();
		record.headers().forEach(header -> headers.put(header.key(), new String(header.value())));
		return headers;
    }
    
    private void setTxId(Map<String, String> headers) {
    	String txId = null;
    	if((txId = headers.remove(TransactionContext.TXID_KEY)) != null) {
    		setTxId(txId);
    	}
    }
}