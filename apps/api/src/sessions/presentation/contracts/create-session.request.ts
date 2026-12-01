import {
  IsBoolean,
  IsEnum,
  IsInt,
  IsOptional,
  IsUrl,
  Equals,
  IsArray,
  ArrayMinSize,
  IsString,
  IsIn,
} from 'class-validator';
import { TRANSFORM_FAMILIES } from '@metamorph/core';
import { SessionMode } from '../../domain/enums/session-mode.enum.js';

export class CreateSessionRequest {
  @IsUrl()
  url!: string;

  @IsOptional()
  @IsEnum(SessionMode)
  mode?: SessionMode;

  @IsOptional()
  @IsInt()
  @Equals(1, {
    message: 'Only one MR per selected transform family is supported',
  })
  generateCount?: number;

  @IsOptional()
  @IsBoolean()
  @Equals(false, { message: 'Weak oracle evaluation is not supported' })
  weakOracle?: boolean;

  @IsOptional()
  @IsArray()
  @ArrayMinSize(1)
  @IsString({ each: true })
  @IsIn([...TRANSFORM_FAMILIES], { each: true })
  transformFamilies?: string[];
}
