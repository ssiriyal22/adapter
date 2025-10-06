package com.aa.nxop.autoconfiguration.kafka.consumer;

import java.time.ZonedDateTime;

import org.springframework.util.StringUtils;

import com.aa.nxop.autoconfiguration.kafka.KafkaConfig.SeekOptions;
import  com.aa.nxop.autoconfiguration.kafka.KafkaConfig;
import static com.aa.nxop.autoconfiguration.kafka.KafkaConfig.ALLOWED_SEEK_TOS;

/**
 * Configuration class to hold/pass seek details.
 *
 * @author 976571
 * @version 1.0
 * @since 09/17/2025
 */

public final class SeekConfig {
	
	public static final String SEEK_TO_BEGIN = KafkaConfig.SEEK_TO_BEGIN;
	public static final String SEEK_TO_END = KafkaConfig.SEEK_TO_END;
	public static final String SEEK_TO_TIMESTAMP = KafkaConfig.SEEK_TO_TIMESTAMP;
	
	private String seekTo;
	private ZonedDateTime absoluteSeekTime;
	private Integer relativeSeekTime;
	private ZonedDateTime absoluteSeekCutoff;	
	private Integer relativeSeekCutoff;
	
	public String getSeekTo() {
		return seekTo;
	}
	
	public void setSeekTo(String seekTo) {
		this.seekTo = seekTo;
	}
	
	public ZonedDateTime getAbsoluteSeekTime() {
		return absoluteSeekTime;
	}
	
	public void setAbsoluteSeekTime(ZonedDateTime absoluteSeekTime) {
		this.absoluteSeekTime = absoluteSeekTime;
	}
	
	public Integer getRelativeSeekTime() {
		return relativeSeekTime;
	}
	
	public void setRelativeSeekTime(Integer relativeSeekTime) {
		this.relativeSeekTime = relativeSeekTime;
	}
	
	public ZonedDateTime getAbsoluteSeekCutoff() {
		return absoluteSeekCutoff;
	}
	
	public void setAbsoluteSeekCutoff(ZonedDateTime absoluteSeekCutoff) {
		this.absoluteSeekCutoff = absoluteSeekCutoff;
	}
	
	public Integer getRelativeSeekCutoff() {
		return relativeSeekCutoff;
	}
	
	public void setRelativeSeekCutoff(Integer relativeSeekCutoff) {
		this.relativeSeekCutoff = relativeSeekCutoff;
	}
	
	SeekOptions validateAndBuildSeekOptions() {
		if(!StringUtils.hasText(seekTo)) {
			throw new IllegalArgumentException("Seek-to is mandatory.");
		}
		SeekOptions seekOptions = new SeekOptions();
		long currentTime = ZonedDateTime.now().toEpochSecond();
		
		seekTo = seekTo.toLowerCase();
		seekOptions.setSeekTo(seekTo);
		if(!ALLOWED_SEEK_TOS.contains(seekTo)) {
			throw new IllegalArgumentException("Invalid seek-to. Valid seek-to are - " + ALLOWED_SEEK_TOS);
		}
		
		if(SEEK_TO_TIMESTAMP.equals(seekTo)) {
			if(absoluteSeekTime == null && relativeSeekTime == null) {
				throw new IllegalArgumentException("Either absolute seek-time or relative seek-time is mandatory.");
			}
			if(absoluteSeekTime != null) {
				seekOptions.setSeekTime(String.valueOf(absoluteSeekTime.toEpochSecond() * 1000));
			} else {
				seekOptions.setSeekTime(String.valueOf((currentTime + relativeSeekTime) * 1000));
			}

			if(absoluteSeekCutoff == null && relativeSeekCutoff == null) {
				throw new IllegalArgumentException("Either absolute seek-cutoff or relative seek-cutoff is mandatory.");
			}
			if(absoluteSeekCutoff != null) {
				if(absoluteSeekCutoff.toEpochSecond() <= currentTime) {
					throw new IllegalArgumentException("Seek-cutoff should be after current time.");
				} else {
					seekOptions.setSeekCutoff(String.valueOf(absoluteSeekCutoff.toEpochSecond() * 1000));
				}
			} else {
				if(relativeSeekCutoff <= 0) {
					throw new IllegalArgumentException("Seek-cutoff should be greater than 0.");
				} else {
					seekOptions.setSeekCutoff(String.valueOf((currentTime + relativeSeekCutoff) * 1000));
				}
			}
		}
		return seekOptions;
	}
}