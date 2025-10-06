package com.aa.nxop.autoconfiguration.transaction;

import com.aa.nxop.utils.GenericUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.util.StringUtils;

/**
 * The class which hold information about the current transaction. It will create a new transaction
 * id if that is not already present. Then it will push the transaction id into the MDC as
 * 'txid'.
 *
 * @author 976571
 * @version 1.0
 * @since 09/11/2025
 */

public final class TransactionContext {

  public static final String TXID_KEY = "nxoptxid";
  private static final Logger LOG = LoggerFactory.getLogger(TransactionContext.class);
  private static final ThreadLocal<String> context = new ThreadLocal<String>();

  private TransactionContext() {
    // Only static methods.
  }

  public static String createTxId() {
    return setTxId(null, false);
  }

  public static String getTxId() {
    return context.get();
  }

  static String setTxId(String txId) {
    return setTxId(txId, true);
  }

  private static String setTxId(String txId, boolean doLog) {
    if (!StringUtils.hasText(txId)) {
      txId = GenericUtil.generateTransactionId();
      if (doLog && LOG.isTraceEnabled()) {
        LOG.trace("Provided transaction id is null, so creating new one - {}", txId);
      }
    }
    context.set(txId);
    MDC.put("txid", txId);
    return txId;
  }

  static void removeTxId() {
    context.remove();
    MDC.remove("txid");
  }
}
