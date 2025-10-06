package com.aa.nxop.autoconfiguration.transaction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Helper class to set the transaction id into {@link TransactionContext}.
 *  
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

public abstract class TransactionHelper {
	
	private static final Logger LOG = LoggerFactory.getLogger(TransactionHelper.class);
	
	protected void setTxId(Object txId) {
		try {
			if(txId != null) {				
				TransactionContext.setTxId(txId.toString());
			} else {
				TransactionContext.setTxId(null);
			}
		} catch (Exception e) {
			if(LOG.isDebugEnabled()) {
				LOG.debug("Error while creating TransactionContext", e);
			}
		}
	}
}