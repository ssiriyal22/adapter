package com.aa.nxop.autoconfiguration.actuator;

import com.aa.nxop.autoconfiguration.actuator.ActuatorProperties.ModelInfo;
import com.aa.nxop.utils.ClassScanner;
import com.aa.nxop.utils.ReflectionUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.info.Info.Builder;
import org.springframework.boot.actuate.info.InfoContributor;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.net.URL;
import java.security.CodeSource;
import java.util.*;

/**
 * Actuator info contributor to collect and show nxop-model details.
 * 
 * @author 977437
 * @since 09/21/2025
 * @version 1.0
 */
public final class ModelInfoContributor implements InfoContributor {
	
	private static final Logger LOG = LoggerFactory.getLogger(ModelInfoContributor.class);
	
	private static final String JAR_NAME_PREFIX = "nxop-model-";
	private static final String BASE_PACKAGE = "com.aa.nxop.model";
	private static final int BASE_PACKAGE_INDEX = BASE_PACKAGE.length() + 1;
	private static final String BUILD_INFO_FILE = "build-info.properties";
	private static final String VERSION_KEY = "version";
	private static final String BUILD_TIME_KEY = "build-time";
	private static final String META_CLASS_FQDN = "com.aa.nxop.model.common.MetaData";
	private static final String DEFAULT_VALUE = "NOT AVAILABLE";
	private static final String EMPTY_VALUE = "EMPTY";
	private static final String BUILD_DATE_KEY = "build-date";
	private static final String LIB_VERSION_KEY = "lib-version";
	private static final String VERSIONS_KEY = "versions";
	private static final String MODEL_NO_VERSIONS_KEY = "model(s) without versions";
	private static final String MODEL_KEY = "model";
	
	private static final String MODEL_NOT_USED = "NXOP data-model is not used";
	private static final String VERSIONS_NOT_LOADED = "Unable to infer versions of nxop data-model schema/classes";
	
	private ModelInfo modeInfoConfig = null;
	private Map<String, Object> modelInfo = null;
	
	public ModelInfoContributor(ModelInfo modelInfoConfig) {
		this.modeInfoConfig = modelInfoConfig;
	}
	
	/**
	 * Builds and contributes nxop model info.
	 * 
	 * @param builder
	 */
	@Override
	public void contribute(final Builder builder) {
		if(modelInfo == null) {
			modelInfo = new LinkedHashMap<String, Object>();
			final Properties libInfo =  loadLibraryDetails();			
			modelInfo.put(LIB_VERSION_KEY, libInfo.getProperty(VERSION_KEY, DEFAULT_VALUE));
			modelInfo.put(BUILD_DATE_KEY, libInfo.getProperty(BUILD_TIME_KEY, DEFAULT_VALUE));			
			final VersionInfo versionInfo = loadModelVersions();
			if(versionInfo != null) {
				modelInfo.put(VERSIONS_KEY, versionInfo.versionMap);
				if(!modeInfoConfig.isShowAll()) {
					modelInfo.put(MODEL_NO_VERSIONS_KEY, versionInfo.noVersionCount);
				}
			} else {
				modelInfo.put(VERSIONS_KEY, VERSIONS_NOT_LOADED);
			}
			
			if(versionInfo == null &&
					!StringUtils.hasText(libInfo.getProperty(VERSION_KEY))) {
				modelInfo.clear();
			}
		}		
		if(modelInfo.isEmpty()) {
			builder.withDetail(MODEL_KEY, MODEL_NOT_USED);
		} else {
			builder.withDetail(MODEL_KEY, modelInfo);
		}
	}
	
	/**
	 * Collect nxop-model library details like version, build date.
	 * 
	 * @return
	 */
	private Properties loadLibraryDetails() {		
		final Properties properties = new Properties();
		final InputStream is = getClass().getClassLoader().getResourceAsStream(BUILD_INFO_FILE);		
		if(is != null) {
			LOG.debug("File name",BUILD_INFO_FILE);
			try {
				properties.load(is);
			} catch (Exception e) {
				LOG.error("Error while loading nxop model build info.", e);
			}
		} else {
			LOG.debug("NXOP model build information not found.");
		}
		
		if(!StringUtils.hasText(properties.getProperty(VERSION_KEY))) {
			LOG.debug("Unable to get nxop model version from {}. Trying to get it from library name.",
					  BUILD_INFO_FILE);
			try {
				final CodeSource source = Class.forName(META_CLASS_FQDN, false, Thread.currentThread().getContextClassLoader())
										 	   .getProtectionDomain()
										 	   .getCodeSource();
				if(source != null) {
					final URL url = source.getLocation();
					if(url != null) {
						String path = url.getPath();
						if(path != null) {
							int lastIndex = path.lastIndexOf(".jar");
							if(lastIndex > 0) {
								path = path.substring(0, lastIndex);
								lastIndex = path.lastIndexOf("/");
								if(lastIndex > 0) {
									final String jarName = path.substring(lastIndex + 1);
									if(jarName.startsWith(JAR_NAME_PREFIX)) {
										properties.setProperty(VERSION_KEY, jarName.substring(JAR_NAME_PREFIX.length()));
									}
								}
							}
						}
						
					}
				}
			} catch (Exception e) {
				LOG.debug("No class defiinition of {} found. Looks like nxop-model library is not used.", META_CLASS_FQDN);
			}
		}
		return properties;
	}
	
	/**
	 * Collect all classes under nxop model base package {@link ModelInfoContributor#BASE_PACKAGE}
	 * and get versions of each class and finally build a map out of it.
	 * 
	 * @return
	 */
	private VersionInfo loadModelVersions() {
		List<Class<?>> klasses = null;
		try {
			klasses = ClassScanner.getClasses(BASE_PACKAGE);
		} catch (Exception e) {
			LOG.error("Error while scanning classes.", e);
		}
		
		if(!CollectionUtils.isEmpty(klasses)) {
			int noVersionCount = 0;
			TreeMap<String, String> versionMap = new TreeMap<String, String>();
			for(Class<?> klass : klasses) {
				String version = getVersion(klass);
				if(version != null) {
					versionMap.put(getName(klass), version);
				} else if(modeInfoConfig.isShowAll()) {
					versionMap.put(getName(klass), DEFAULT_VALUE);
				} else {
					noVersionCount++;
				}
			}
			VersionInfo versionInfo = new VersionInfo();
			versionInfo.versionMap = versionMap;
			versionInfo.noVersionCount = noVersionCount;
			return versionInfo;			
		} else {
			LOG.debug("No classes found in the package '{}'", BASE_PACKAGE);
		}
		return null;
	}
	
	/**
	 * Get the class name by stripping base package {@link ModelInfoContributor#BASE_PACKAGE}.
	 * 
	 * @param klass
	 * @return
	 */
	private String getName(final Class<?> klass) {
		return klass.getName().substring(BASE_PACKAGE_INDEX);
	}
	
	/**
	 * Get the version of each model class by using reflection.
	 * 
	 * @param klass
	 * @return
	 */
	private String getVersion(final Class<?> klass) {
		String modelVersion = null;
		try {
			final Constructor<?> constructor = klass.getConstructor();
			final Object object = constructor.newInstance();
			final Object version = ReflectionUtil.getValueFromFeild(object, "version");
			if(version == null) {
				modelVersion = EMPTY_VALUE;
			} else {
				modelVersion = version.toString();
			}
		} catch (Exception e) {
			if(LOG.isTraceEnabled()) {
				LOG.trace("({})Error while getting version - {} > {}", 
						  klass.getName(), e.getClass().getName(), e.getMessage());
			}
		}
		return modelVersion;
	}
	
	private class VersionInfo {
		private TreeMap<String, String> versionMap;
		private int noVersionCount;

	}		
}

